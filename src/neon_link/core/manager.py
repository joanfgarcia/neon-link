import asyncio
import json
import logging
import os
import sqlite3
import threading
import time
from datetime import UTC, datetime

from neon_link.core.crypto import IdentityManager
from neon_link.core.middleware import CryptoPipeline
from neon_link.core.webhook import WebhookNotifier
from neon_link.db import get_connection
from neon_link.plugins.base import NetworkPlugin, PermanentEgressError

logger = logging.getLogger(__name__)


# Egress retry policy — por TIEMPO, no por número de intentos: un envío fallido se
# reintenta con backoff exponencial (BASE, x2, tope MAX) mientras el mensaje tenga
# menos de MAX_AGE. Un corte de red corto (vuelta de suspensión, wifi) no pierde
# el mensaje, y uno roto no se martillea cada segundo.
def _env_float(name: str, default: float) -> float:
	try:
		return float(os.getenv(name, default))
	except (TypeError, ValueError):
		logger.warning(f"[Manager] Invalid {name}={os.getenv(name)!r}; using {default}")
		return default


EGRESS_BACKOFF_BASE_S = _env_float("NEON_EGRESS_BACKOFF_BASE_S", 5.0)
EGRESS_BACKOFF_MAX_S = _env_float("NEON_EGRESS_BACKOFF_MAX_S", 300.0)
EGRESS_MAX_AGE_S = _env_float("NEON_EGRESS_MAX_AGE_H", 24.0) * 3600
# Un mensaje solo se abandona por edad tras EGRESS_MIN_ATTEMPTS intentos: tras una
# suspensión de más de MAX_AGE, el primer fallo (wifi aún caído) no lo descarta.
EGRESS_MIN_ATTEMPTS = 8
# Recording SENT is retried this many times on a locked DB before giving up for this poll.
_SENT_RECORD_TRIES = 5


class PluginManager:
	def __init__(self, webhook_notifier: WebhookNotifier, identity_manager: IdentityManager, agent_id: str):
		self.plugins: dict[str, NetworkPlugin] = {}
		self.webhook_notifier = webhook_notifier
		self.identity_manager = identity_manager
		self.pipeline = CryptoPipeline(identity_manager, agent_id)
		self.running = False
		# Outbox ids delivered whose SENT could not be recorded (DB locked): never re-sent.
		self._delivered_unrecorded: set[int] = set()

	def register(self, plugin: NetworkPlugin):
		"""Registra un plugin y le inyecta el callback de llegada de eventos."""
		logger.info(f"Registrando plugin: {plugin.name}")
		# El callback del plugin apunta directamente al Ingress del Pipeline
		plugin.register_callback(self.pipeline.process_ingress)
		self.plugins[plugin.name] = plugin

		# Publish keys if plugin is firebase or rings
		if plugin.name in ["firebase", "rings"] and hasattr(plugin, "publish_my_key_package"):
			plugin.publish_my_key_package(self.pipeline.get_public_key_package())

	async def start_all(self):
		self.running = True
		for name, plugin in self.plugins.items():
			logger.info(f"Iniciando {name}...")
			await plugin.start()

		self.t_egress = threading.Thread(target=self._poll_outbox_loop)
		self.t_egress.daemon = True
		self.t_egress.start()

	async def stop_all(self):
		self.running = False
		for name, plugin in self.plugins.items():
			logger.info(f"Deteniendo {name}...")
			await plugin.stop()

		if hasattr(self, "t_egress"):
			self.t_egress.join(timeout=2.0)

	def _resolve_session(self, session_id: str) -> str:
		"""Translates a UUID session_id back to the physical channel_user_id. Fallbacks to itself if not found (legacy)."""
		conn = get_connection()
		try:
			conn.row_factory = sqlite3.Row
			cursor = conn.cursor()
			cursor.execute("SELECT channel_user_id FROM sessions_mapping WHERE session_id = ?", (session_id,))
			row = cursor.fetchone()
			if row:
				return row["channel_user_id"]
			return session_id
		finally:
			conn.close()

	def _poll_outbox_loop(self):
		"""Poll SQLite outbox and route through Egress Pipeline"""
		logger.info("[Manager] Started Outbox Polling for Egress...")
		loop = asyncio.new_event_loop()
		asyncio.set_event_loop(loop)

		while self.running:
			conn = None
			try:
				conn = get_connection()
				conn.row_factory = sqlite3.Row
				cursor = conn.cursor()
				rows = due_outbox_rows(cursor, time.time())

				for row in rows:
					self._process_outbox_row_contained(loop, cursor, row)
					# Commit per message: the write lock is never held across network
					# sends, and a crash mid-batch never re-sends what was delivered.
					conn.commit()
			except Exception as e:
				logger.error(f"[Manager] Outbox polling error: {e}")
			finally:
				if conn is not None:
					conn.close()

			time.sleep(1.0)

	def _process_outbox_row_contained(self, loop, cursor, row) -> None:
		"""Per-message containment: one bad message must NEVER abort the batch
		(it used to: an exception escaped to the outer handler and blocked every
		subsequent message forever)."""
		try:
			self._process_outbox_row(loop, cursor, row)
		except PermanentEgressError as e:
			logger.error(f"[Manager] Undeliverable outbox msg {row['id']}: {e}")
			self._fail_outbox_msg(cursor, row, row["channel"], f"undeliverable: {e}")
		except Exception as e:
			logger.exception(f"[Manager] Egress error for msg {row['id']} ({e}); will retry")
			self._schedule_retry(cursor, row, f"processing error: {e}")

	def _process_outbox_row(self, loop, cursor, row) -> None:
		"""Process a single outbox row. Raises PermanentEgressError for messages
		that can never be delivered; any other failure is retried with backoff."""
		if row["id"] in self._delivered_unrecorded:
			# Already delivered on a previous poll; only the SENT write is missing.
			self._mark_sent(cursor, row)
			return
		channel = row["channel"]
		if channel not in self.plugins:
			# Not registered in THIS process (plugin disabled/failed to start):
			# retried with backoff, so a restart with the plugin back delivers it.
			self._schedule_retry(cursor, row, f"unknown channel: {channel}")
			return

		plugin = self.plugins[channel]
		try:
			payload_json = json.loads(row["payload"])
		except (TypeError, ValueError) as e:
			raise PermanentEgressError(f"corrupt payload: {e}") from e
		if not isinstance(payload_json, dict):
			raise PermanentEgressError(f"payload is not an object: {type(payload_json).__name__}")
		# Los canales locales (p.ej. `soul`) necesitan el sobre completo, no el
		# campo `text` de los canales conversacionales. El plugin lo declara con
		# `raw_payload = True`.
		text = row["payload"] if getattr(plugin, "raw_payload", False) is True else payload_json.get("text", "No text provided")
		session_id = row["channel_user_id"]

		# Translate UUID session back to the real channel_user_id; ids without a
		# mapping fall back to themselves (legacy rows already carry the chat id).
		# A recipient the network rejects surfaces as a send failure.
		recipient_id = self._resolve_session(session_id)

		# Pass through CryptoPipeline
		plugin.last_receipt = None  # un recibo viejo no puede atribuirse a esta fila
		success = loop.run_until_complete(self.pipeline.process_egress(plugin, recipient_id, text))

		if success:
			self._mark_sent(cursor, row, getattr(plugin, "last_receipt", None))
			return
		self._schedule_retry(cursor, row, "send failed")

	def _mark_sent(self, cursor, row, receipt: dict | None = None) -> None:
		"""Record a delivered message as SENT. A locked DB must not turn a delivery
		into a retry (that re-sends it): the write is retried, and if it still fails
		the id is remembered so the next poll only records it.

		Con `receipt` (lo que devolvió el proveedor) se guarda además QUÉ id aceptó y
		SU marca de tiempo: sin eso, `SENT` sólo significaba «respondió 200» y una
		llegada tardía no se podía diagnosticar (ni descartar) desde este lado.
		"""
		sent_at, provider_id = _receipt_fields(receipt)
		for attempt in range(_SENT_RECORD_TRIES):
			try:
				cursor.execute(
					"UPDATE outbox SET status = 'SENT', sent_at = ?, provider_message_id = ? WHERE id = ?",
					(sent_at, provider_id, row["id"]),
				)
				self._delivered_unrecorded.discard(row["id"])
				logger.info(_delivery_line(row, receipt))
				return
			except sqlite3.OperationalError as e:
				if attempt == _SENT_RECORD_TRIES - 1:
					self._delivered_unrecorded.add(row["id"])
					logger.error(f"[Manager] Msg {row['id']} delivered but SENT not recorded ({e}); will record next poll")
					return
				time.sleep(0.2 * (attempt + 1))

	def _schedule_retry(self, cursor, row, reason: str) -> None:
		"""Backoff the row, or dead-letter it once it is older than EGRESS_MAX_AGE_S."""
		retries = (row["retries"] or 0) + 1
		age_s = _row_age_s(row)
		if age_s >= EGRESS_MAX_AGE_S and retries >= EGRESS_MIN_ATTEMPTS:
			self._fail_outbox_msg(cursor, row, row["channel"], f"{reason}; gave up after {retries} attempts ({age_s / 3600:.1f}h old)")
			logger.error(f"[Manager] Egress gave up on msg {row['id']} after {retries} attempts. Moved to dead_letters.")
			return
		delay = min(EGRESS_BACKOFF_BASE_S * 2 ** min(retries - 1, 16), EGRESS_BACKOFF_MAX_S)
		cursor.execute("UPDATE outbox SET retries = ?, next_attempt_at = ? WHERE id = ?", (retries, time.time() + delay, row["id"]))
		logger.warning(f"[Manager] Egress failed for msg {row['id']} ({reason}); retry {retries} in {delay:.0f}s")

	def _fail_outbox_msg(self, cursor, row, channel, reason: str) -> None:
		"""Mark an outbox row FAILED and record it in dead_letters (undeliverable or
		aged out). `neon-link redrive` puts it back in the queue."""
		cursor.execute("UPDATE outbox SET status = 'FAILED' WHERE id = ?", (row["id"],))
		cursor.execute(
			"INSERT INTO dead_letters (original_table, original_id, channel, channel_user_id, payload, error_reason) VALUES (?, ?, ?, ?, ?, ?)",
			("outbox", row["id"], channel, row["channel_user_id"], row["payload"], reason),
		)

	def get_plugin(self, name: str) -> NetworkPlugin:
		return self.plugins[name]


def due_outbox_rows(cursor, now: float, *, channel: str | None = None, limit: int | None = None) -> list:
	"""Filas PENDING que ya vencen (RFC-OBS-006, entrega diferida).

	Respeta DOS relojes distintos:
	- `next_attempt_at`: backoff de un reintento (un fallo anterior).
	- `deliver_after`: la fecha en que el mensaje debe entregarse. Antes no se
	selecciona y **no cuenta como reintento**.

	`channel=None` es el poll general (excluye `soul`, que tiene el suyo);
	`channel="soul"` es el del SoulHub.
	"""
	where = "status = 'PENDING'"
	params: list = []
	if channel is None:
		where += " AND channel != 'soul'"
	else:
		where += " AND channel = ?"
		params.append(channel)
	where += " AND (next_attempt_at IS NULL OR next_attempt_at <= ?)"
	where += " AND (deliver_after IS NULL OR deliver_after <= ?)"
	params += [now, now]
	sql = (
		"SELECT *, (julianday('now') - julianday(CASE WHEN deliver_after IS NOT NULL "
		"THEN datetime(deliver_after, 'unixepoch') ELSE created_at END)) * 86400.0 AS age_s "
		f"FROM outbox WHERE {where} ORDER BY created_at ASC, id ASC"
	)
	if limit:
		sql += " LIMIT ?"
		params.append(int(limit))
	cursor.execute(sql, tuple(params))
	return cursor.fetchall()


def _row_age_s(row) -> float:
	"""Age of an outbox row in seconds (`age_s` computed by the poll query)."""
	try:
		age = row["age_s"]
	except (IndexError, KeyError):
		return 0.0
	return float(age) if age is not None else 0.0


def _row_created_epoch(row) -> float | None:
	"""`created_at` de la fila como epoch UTC (SQLite lo guarda sin zona: es UTC)."""
	try:
		raw = row["created_at"]
	except (IndexError, KeyError):
		return None
	if not raw:
		return None
	try:
		return datetime.strptime(str(raw)[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC).timestamp()
	except ValueError:
		return None


def _receipt_fields(receipt: dict | None) -> tuple[str, str | None]:
	"""`(sent_at, provider_message_id)` para el UPDATE del outbox.

	`sent_at` es la marca del PROVEEDOR cuando la hay — es la única prueba de cuándo
	aceptó el mensaje; si no, la nuestra, que sólo testifica que la llamada volvió 200.
	"""
	now = datetime.now(UTC)
	stamp = (receipt or {}).get("date")
	sent_at = datetime.fromtimestamp(float(stamp), UTC) if isinstance(stamp, (int, float)) else now
	ids = list((receipt or {}).get("message_ids") or [])
	if not ids and (receipt or {}).get("message_id") is not None:
		ids = [receipt["message_id"]]
	provider_id = ",".join(str(i) for i in ids) or None
	return (sent_at.strftime("%Y-%m-%d %H:%M:%S"), provider_id)


def _delivery_line(row, receipt: dict | None) -> str:
	"""Línea de log del envío: qué id aceptó el proveedor y su desfase contra `created_at`.

	Un desfase > 60 s se loguea como WARNING porque significa que el retraso ocurrió
	**antes** del cliente: el mensaje entró tarde en la nube del proveedor, no se
	quedó dormido en el dispositivo del operador.
	"""
	line = f"[Manager] Processed Egress for msg {row['id']} via {row['channel']}"
	if not receipt:
		return line
	parts: list[str] = []
	ids = list(receipt.get("message_ids") or [])
	if ids:
		parts.append("id=" + ",".join(str(i) for i in ids))
	stamp = receipt.get("date")
	if isinstance(stamp, (int, float)):
		parts.append(datetime.fromtimestamp(float(stamp), UTC).isoformat(timespec="seconds"))
		created = _row_created_epoch(row)
		if created is not None:
			delta = float(stamp) - created
			parts.append(f"Δt {delta:+.0f}s vs created_at")
			if delta > 60:
				logger.warning(
					f"[Manager] Msg {row['id']} accepted by the provider {delta:.0f}s after it was queued; "
					"the delay is upstream of the client, not the device"
				)
	return line + (" → " + " · ".join(parts) if parts else "")


def redrive_outbox_dead_letters(conn, ids: list[int] | None = None) -> tuple[int, list[int]]:
	"""Requeue dead-lettered OUTBOX messages: all (`ids=None`) or the given dead_letter ids.

	The outbox row goes back to PENDING with a fresh clock (retries, backoff and
	created_at reset, so the age cap starts over); if that row is gone (purged)
	the message is re-inserted from the dead letter's own payload. The dead_letter
	entry is removed. Returns (requeued, requested ids that were not found).
	"""
	query = "SELECT id, original_id, channel, channel_user_id, payload FROM dead_letters WHERE original_table = 'outbox'"
	params: list = []
	if ids:
		query += f" AND id IN ({','.join('?' * len(ids))})"
		params = list(ids)
	letters = conn.execute(query, params).fetchall()
	found = {letter[0] for letter in letters}
	missing = [i for i in (ids or []) if i not in found]
	requeued = 0
	for letter_id, outbox_id, channel, channel_user_id, payload in letters:
		cur = conn.execute(
			"UPDATE outbox SET status = 'PENDING', retries = 0, next_attempt_at = NULL, deliver_after = NULL, sent_at = NULL, provider_message_id = NULL, created_at = CURRENT_TIMESTAMP "
			"WHERE id = ? AND status = 'FAILED'",
			(outbox_id,),
		)
		if not cur.rowcount:
			conn.execute(
				"INSERT INTO outbox (channel, channel_user_id, payload) VALUES (?, ?, ?)",
				(channel, channel_user_id, payload),
			)
		conn.execute("DELETE FROM dead_letters WHERE id = ?", (letter_id,))
		requeued += 1
	conn.commit()
	return requeued, missing
