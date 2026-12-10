"""
The twin module implements the Twin class and the function related
to the lifecycle of twins entities.
"""

from __future__ import annotations
import asyncio
from contextlib import suppress
import base64
import orjson as json
import logging
import os
from typing import Callable, Any, Optional, List
import signal
import ssl
import sys
import async_timeout
import cbor2
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa, ec
import polars as pl
import websockets
from gmqtt import Client as MQTTClient
from gmqtt import Subscription
import rembus.protocol as rp
import rembus.settings as rs
import rembus.builtins as builtins
import rembus.telemetry as telemetry
from rembus.core import (
    RbURL,
    Supervised,
    FutureResponse,
    tenant_of,
    response_data,
    bytes_to_b64,
)
from rembus.router import bottom_router, top_router, twin_down, get_response
from rembus.keyspace import KeySpaceRouter, build_space_re
from rembus.db import with_lock_retry

__all__ = [
    "Twin",
    "MqttTwin",
    "ReplTwin",
    "WsTwin",
    "exposed_topics_for_twin",
    "init_twin",
    "save_twin",
]

logger = logging.getLogger(__name__)


async def init_twin(
    router,
    uid: RbURL,
    enc: int,
    isserver: bool,
    failovers: list[RbURL] | None = None,
):
    """
    Create and initialize a Twin instance for the component identified by `uid`.

    This function sets up the messaging Twin for the specified component,
    handling all necessary initialization.

    Parameters
    ----------
    router : Router
        The Rembus router to connect or interact with.
    uid : RbURL
        The unique identifier of the component.
    enc : int
        The message encoding type (e.g., `rp.CBOR` or `rp.JSON`).
    isserver : bool
        Indicates whether the Twin should operate as a server (broker)
        or as a client (connected component).
    failovers : list of RbURL, optional
        Alternative endpoints tried in order after `uid` when a connection
        attempt fails.

    Returns
    -------
    Twin
        The initialized Twin instance. If `isserver` is `True`, a
        ReplTwin representing the broker is returned instead of a
        connected client Twin.

    Notes
    -----
    A ReplTwin is a special Twin that represents a broker itself,
    rather than a connected client component.
    """
    if uid.protocol in ["ws", "wss"]:
        cmp = WsTwin(uid, bottom_router(router), not isserver, enc)
    elif uid.protocol in ["mqtt", "mqtts"]:
        cmp = MqttTwin(uid, bottom_router(router), not isserver, enc)
    else:
        cmp = ReplTwin(uid, bottom_router(router), not isserver, enc)
    cmp.failovers = list(failovers or [])
    await cmp.start()
    router.id_twin[uid.twkey] = cmp
    try:
        await builtins.load_callbacks(cmp)
        if not cmp.isbroker():
            if router.config.start_anyway:
                cmp.handler["phase"] = lambda: "RECONNECTING"
                await cmp.inbox.put("reconnect")
            else:
                await cmp.connect()
    except Exception:
        await cmp.close()
        raise
    return cmp


def sync_table(
    db, table_name: str, current_df: pl.DataFrame, new_df: pl.DataFrame
):
    """
    Synchronize a db table by removing rows not in `new_df`
    and adding rows not in `current_df`.
    """
    fields = current_df.columns

    conds = ["df.name = t.name"]
    for field in fields:
        conds.append(f"df.{field} = t.{field}")
    cond_str = " AND ".join(conds)

    # Find rows in current_df that are not in new_df (rows to delete)
    df = current_df.join(new_df, on=fields, how="anti")

    if not df.is_empty():
        # Delete rows that exist in current but not in new
        db.sql(f"""
            DELETE FROM {table_name} t WHERE EXISTS (
                SELECT 1 FROM df WHERE {cond_str}
            )
        """)

    # Find rows in new_df that are not in current_df (rows to insert)
    df = new_df.join(current_df, on=fields, how="anti")

    if not df.is_empty():
        db.sql(f"INSERT INTO {table_name} SELECT * FROM df")


def _sync_twin_once(
    db, router_name: str, twin_name: str, table_name: str, new_df: pl.DataFrame
):
    current_df = db.sql(
        f"""
        SELECT * FROM {table_name} 
        WHERE name = ? AND twin = ?
    """,
        params=[router_name, twin_name],
    ).pl()

    sync_table(db, table_name, current_df, new_df)


def sync_twin(
    db, router_name: str, twin_name: str, table_name: str, new_df: pl.DataFrame
):
    """Synchronize a twin's data in a specific table.

    The whole read-diff-write sequence is retried (via
    `with_lock_retry`) as a unit on transient `database is locked`
    errors: an independent component's connection may be touching the
    same on-disk DuckLake catalog concurrently, and since the
    read-then-diff logic always recomputes against the current table
    contents, retrying the entire operation is safe/idempotent.
    """
    with_lock_retry(
        _sync_twin_once, db, router_name, twin_name, table_name, new_df
    )


def exposed_topics_for_twin(router, twin) -> List[str]:
    """
    Get list of topics exposed by this twin.
    """
    exposed = []
    for topic, twins in router.exposers.items():
        if twin in twins:
            exposed.append(topic)
    return exposed


def save_twin(twin):
    """
    Save twin data (subscribers, exposers, and marks) to the database.
    """
    router = twin.router
    tid = twin.rid
    name = router.id
    db = router.db

    # Save subscriber data (also when empty, to persist the removal of the
    # last subscription)
    current_df = pl.DataFrame(
        {
            "name": [name] * len(twin.msg_from),
            "twin": [tid] * len(twin.msg_from),
            "topic": list(twin.msg_from.keys()),
            "msg_from": list(twin.msg_from.values()),
        },
        schema={
            "name": pl.String,
            "twin": pl.String,
            "topic": pl.String,
            "msg_from": pl.Float64,
        },
    )
    sync_twin(db, name, tid, "subscriber", current_df)

    # Save exposer data
    exposed_topics = exposed_topics_for_twin(router, twin)
    if exposed_topics:
        current_df = pl.DataFrame(
            {
                "name": [name] * len(exposed_topics),
                "twin": [tid] * len(exposed_topics),
                "topic": exposed_topics,
            }
        )
        sync_twin(db, name, tid, "exposer", current_df)

    # Save mark data
    current_df = pl.DataFrame(
        {"name": [name], "twin": [tid], "mark": [twin.mark]}
    )
    sync_twin(db, name, tid, "mark", current_df)


def get_ssl_context(client_cert=None, client_key=None):
    """Create an SSL context for secure connections.

    If `client_cert` is provided, it is loaded (with the optional
    `client_key`) to authenticate the client via mutual TLS.
    """
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ca_crt = os.getenv("HTTP_CA_BUNDLE") or rs.rembus_ca()
    if os.path.isfile(ca_crt):
        ssl_context.load_verify_locations(ca_crt)
    else:
        logger.warning("CA file not found: %s", ca_crt)
    if client_cert:
        ssl_context.load_cert_chain(client_cert, keyfile=client_key)
    return ssl_context


class Twin(Supervised):
    """
    A Twin represents a Rembus component, either as a client or server.
    It handles the connection, message sending and receiving, and provides
    methods for RPC, pub/sub, and other commands interactions.
    """

    def __init__(
        self,
        uid: RbURL,
        router: Supervised,
        isclient: bool = True,
        enc: int = rp.CBOR,
    ):
        super().__init__()
        self.isclient = isclient
        self.enc = enc
        self._router = router
        self.socket: Any = None
        self.receiver = None
        self.overwritten = False
        # True after the component has proved its identity (attestation).
        self.isauth: bool = False
        # Outstanding Register/Rekey nonces:
        # (op, cid) => (nonce, deadline, secret resolved at the challenge).
        self.pin_nonces: dict[tuple[int, str], tuple[bytes, float, Any]] = {}
        # True for a twin created for a component connected to this router.
        self.inbound: bool = False
        self._challenge_fut: Optional[FutureResponse] = None
        self.uid = uid
        self._tenant: Optional[tuple[str, str]] = None        # Alternative endpoints, tried in order after `uid`.
        self.failovers: list[RbURL] = []
        self.handler: dict[str, Callable[..., Any]] = {}
        self.outreq: dict[int, FutureResponse] = {}
        self.reconnect_task: Optional[asyncio.Task[None]] = None
        self.ackdf: dict[int, int] = {}  # msgid => ts
        self.handler["phase"] = lambda: "CLOSED"
        self.isreactive: bool = False
        self.msg_from: dict[str, float] = {}
        self.mark: int = 0
        self._signal_shutdown_task: Optional[asyncio.Task[None]] = None

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return self.uid.id

    def __eq__(self, other):
        return isinstance(other, Twin) and self.rid == other.rid

    def __lt__(self, other):
        return len(self.outreq) < len(other.outreq)

    @property
    def db_attach(self):
        """Return the DuckDB ATTACH directive."""
        return self.router.config.db_attach  # type: ignore[return-value]

    @property
    def db(self):
        """Return the database associated with this twin."""
        return self.router.db  # type: ignore[return-value]

    @property
    def rid(self):
        """Return the unique id of the rembus component."""
        return self.uid.id

    @rid.setter
    def rid(self, rid: str):
        self.uid.hasname = True
        self.uid.id = rid

    @property
    def twkey(self):
        """Return the twin key"""
        return f"{self.uid.twkey}"

    @property
    def router(self):
        """Return the top router associated with this twin."""
        return top_router(self._router)

    @property
    def ctx(self):
        """Return the shared context associated with this twin."""
        return top_router(self._router).shared

    @router.setter
    def router(self, plugin: Supervised):
        self._router = plugin

    @property
    def tenant(self) -> str:
        """Return the tenant of the twin, resolved once per component id."""
        rid = self.rid
        cached = self._tenant
        if cached is None or cached[0] != rid:
            enabled = self.router.config.tenants_enabled  # type: ignore[union-attr]
            cached = self._tenant = (rid, tenant_of(rid, enabled))
        return cached[1]

    @property
    def broker_dir(self) -> str:
        """Return the directory of this broker."""
        return rs.broker_dir(self.router.id)

    @property
    def ismqtt(self):
        """Check if twin speaks MQTT."""
        return False

    def isadmin(self):
        """
        Return True if the current object has administrative privileges.

        Checks whether the component name is listed among
        the broker's administrators.
        """
        return self.rid in self.router.admins

    def isbroker(self):
        """
        Return True if this object represents a server or broker handle.

        Used to identify objects that act as message brokers within the system.
        """

    def isopen(self):
        """
        Return True if the twin is currently connected.

        Checks the connection state of the underlying socket.
        """

    async def connect(self):
        """Connect to a broker."""

    async def response(self, status: int, msg: Any, data: Any = None):
        """
        Send a response message to the component managed by this Twin.

        Parameters
        ----------
        status : int
            The status code of the response.
        msg : Any
            The message content or description.
        data : Any, optional
            Optional additional data to include in the response (default is None).
        """
        outmsg: Any = rp.ResMsg(id=msg.id, status=status, data=data)
        await self.send(outmsg)

    def inject(self, data: Any):
        """
        Inject data into the router's shared context.

        Stores the provided ``data`` in the top router's shared attribute,
        initializing or updating the shared context for components.

        Parameters
        ----------
        data : Any
            The object to store in the shared context.
        """
        self.router.shared = data

    async def _reconnect(self):
        logger.debug("[%s]: reconnecting ...", self)
        while True:
            try:
                await self.connect()
                await self.setup()
                self.reconnect_task = None
                break
            except rp.RembusAuthError as e:
                # Authentication failures are not retried.
                logger.error("[%s] reconnect aborted: %s", self, e)
                self.handler["phase"] = lambda: "CLOSED"
                self.reconnect_task = None
                break
            except Exception as e:  # pylint: disable=broad-exception-caught
                logger.info("[%s] reconnect: %s", self, e)
                await asyncio.sleep(2)

    def register_shutdown(self):
        """
        Register signal handlers to gracefully shut down the component.

        On non-Windows platforms, this adds handlers for SIGINT and SIGTERM
        that schedule the asynchronous :meth:`close` method. This ensures the
        component can perform cleanup when the process is interrupted
        or terminated.
        """
        if sys.platform != "win32":
            loop = asyncio.get_running_loop()

            def _handle_signal():
                self._signal_shutdown_task = asyncio.create_task(
                    self.close()
                )

            loop.add_signal_handler(signal.SIGINT, _handle_signal)
            loop.add_signal_handler(signal.SIGTERM, _handle_signal)

    async def _shutdown(self):
        """Twin cleanup logic when shutting down."""
        logger.debug("[%s] twin shutdown", self)
        if self.db is not None:
            # A replaced twin must not mark its successor as down.
            replaced = self.router.id_twin.get(self.twkey) not in (None, self)
            if self.uid.hasname and self.socket and not replaced:
                await twin_down(self)
            # `save_twin` below runs a synchronous query against
            # `self.db` (== `self.router.db`). If the router's periodic
            # `data_at_rest` archiver is still writing to that same
            # connection in a background thread (see
            # `Router._save_data_at_rest_in_background`), wait for it
            # to finish first so the two never touch the connection at
            # the same time (DuckDB connections are not safe for
            # concurrent use, and the DuckLake catalog's SQLite-backed
            # metadata file raises "database is locked" otherwise).
            pending_save = getattr(self.router, "_data_at_rest_task", None)
            if pending_save is not None and not pending_save.done():
                await pending_save
            # Anonymous twins have a random id never reused: persisting
            # them would only accumulate orphan rows.
            if self.uid.hasname:
                save_twin(self)

        if self.uid.isbroker():
            await self._shutdown_twins()

        if self.isclient or self.uid.isbroker():
            await self._shutdown_router()

        await self._close_socket()
        await self._cancel_task("receiver")
        await self._cancel_task("reconnect_task")

    async def _shutdown_router(self):
        """Shut down every Supervised router in the chain bound to this twin.

        ``self._router`` may point to a plugin (e.g. a ``KeySpaceRouter``)
        installed in front of the core router by :func:`add_plugin`. Only
        shutting down ``self.router`` (the core router) would leave such
        plugins' supervisor tasks running forever, so walk the whole
        downstream chain instead.
        """
        router = self._router
        seen: set[int] = set()
        while router is not None and id(router) not in seen:
            seen.add(id(router))
            await router.shutdown()
            router = router.downstream

    async def _close_socket(self):
        self.socket = None

    async def _cancel_task(self, name: str):
        task = getattr(self, name, None)
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            setattr(self, name, None)

    async def _shutdown_twins(self):
        # Close the twins (or the components of the pool)
        for t in list(self.router.id_twin.values()):
            t.handler["phase"] = lambda: "CLOSED"
            if t.socket is not None:
                await t.shutdown()

    async def _task_impl(self):
        logger.debug("[%s] task started", self)
        while True:
            msg: Any = await self.inbox.get()
            logger.debug("[%s] twin_task: %s", self, msg)
            if msg == "reconnect":
                if not self.reconnect_task:
                    self.reconnect_task = asyncio.create_task(self._reconnect())
            elif msg == "shutdown":
                break
            elif isinstance(msg, rp.RpcReqMsg):
                await self._rpc_to_target(msg)

    async def _rpc_to_target(self, msg):
        await self.send(msg)
        futreq = FutureResponse(None, msg.data)
        self.outreq[msg.id] = futreq
        response = await self.wait_response(futreq)
        await msg.twin.send(response)
        if response.status == rp.STS_OK:
            await self.router.broadcast_rpc_result(msg)

    async def twin_receiver(self):
        """Receive messages from the WebSocket connection."""
        logger.debug("[%s] client is connected", self)
        conn_enc = None  # encoding fixed by the first message of the connection
        try:
            while self.socket is not None:
                result: str | bytes = await self.socket.recv()
                enc = rp.JSON if isinstance(result, str) else rp.CBOR
                if conn_enc is None:
                    conn_enc = enc
                elif enc != conn_enc:
                    logger.warning("[%s] encoding changed on connection", self)
                    await self.socket.close(
                        rp.WS_CLOSE_UNSUPPORTED, "encoding mismatch"
                    )
                    break
                try:
                    if isinstance(result, str):
                        self.enc = rp.JSON
                        msg = rp.jsonrpc_parse(result)
                    else:
                        self.enc = rp.CBOR
                        pkt: list[Any] = cbor2.loads(result)
                        msg = rp.cbor_parse(pkt)
                except Exception as e:  # pylint: disable=broad-except
                    # Empty, truncated or undecodable message: the connection
                    # is closed, no Response is sent.
                    logger.warning("[%s] malformed packet: %s", self, e)
                    await self.socket.close(
                        rp.WS_CLOSE_MALFORMED, "malformed message"
                    )
                    break

                msg.twin = self
                await self._eval_input(msg)
        except (
            websockets.ConnectionClosedOK,
            websockets.ConnectionClosedError,
        ) as e:
            logger.debug("connection closed: %s", e)
        except Exception as e:  # pylint: disable=broad-exception-caught
            logger.warning("[%s] error: %s", self, e)
        finally:
            if self.isclient and getattr(self.socket, "close_code", None) == (
                rp.WS_CLOSE_AUTH_TIMEOUT
            ):
                logger.info("[%s] closed: authentication timeout", self)
                self.handler["phase"] = lambda: "CLOSED"
            if (
                self.isclient
                and getattr(self.socket, "close_code", None)
                == rp.WS_CLOSE_OVERWRITTEN
            ):
                # Replaced by a newer connection with the same cid:
                # reconnecting would just evict that one in turn.
                logger.warning("[%s] connection overwritten", self)
                self.handler["phase"] = lambda: "CLOSED"
            if self.isclient and self.handler["phase"]() == "CONNECTED":
                logger.debug("[%s] twin_receiver done", self)
                await self.inbox.put("reconnect")
            else:
                # A replaced twin must not evict its successor registered
                # under the same key (see overwrite_connection).
                if self.router.id_twin.get(self.twkey) is self:
                    self.router.id_twin.pop(self.twkey, None)
                await self.shutdown()

            self.receiver = None

    async def future_request(self, msgid: int):
        """
        Return the :class:`asyncio.Future` associated with a given message ID.

        Parameters
        ----------
        msgid : int
            The identifier of the message whose future is requested.

        Returns
        -------
        asyncio.Future
            The Future object corresponding to the message ID.
        """
        fut = self.outreq.pop(msgid, None)
        if fut is None:
            logger.warning(
                "[%s] recv unknown msg id %s",
                self,
                rp.tohex(rp.to_bytes(msgid)),
            )
        elif fut.future.done():
            return None

        return fut

    async def _response_msg(self, msg: rp.ResMsg):
        if msg.id == rp.CONNECTION_ID and msg.id not in self.outreq:
            # Challenge received by an anonymous component: the router decides
            # whether to accept it (loopback) or to disconnect it.
            logger.debug("[%s] ignoring authentication challenge", self)
            return

        fut = await self.future_request(msg.id)
        if fut:
            fut.future.set_result(msg)

    async def _ack_msg(self, msg: rp.AckMsg):
        logger.debug("[%s] pubsub ack: %s", self, msg.id)
        fut = await self.future_request(msg.id)
        if fut:
            if fut.data:
                await self.send(rp.Ack2Msg(id=msg.id))

            fut.future.set_result(True)

    async def _ack2_msg(self, msg: rp.Ack2Msg):
        mid = msg.id
        if mid in self.ackdf:
            logger.debug("[%s] ack2: deleting pubsub ack %s", self, mid)
            del self.ackdf[mid]
        return

    async def _eval_input(self, msg: rp.RembusMsg):
        """
        Receive the incoming message and dispatch
        it to the appropriate handler.
        """

        if isinstance(msg, rp.ResMsg):
            await self._response_msg(msg)
        elif isinstance(msg, rp.AckMsg):
            await self._ack_msg(msg)
        elif isinstance(msg, rp.Ack2Msg):
            await self._ack2_msg(msg)
        else:
            if telemetry.ENABLED and isinstance(msg, rp.PubSubMsg):
                telemetry.received(self, msg)
            self._router.inbox.put_nowait(msg)

    async def send(self, msg: rp.RembusMsg):
        """
        Send a message through the Rembus messaging system.

        Parameters
        ----------
        msg : :class:`rembus.protocol.RembusMsg`
            The message to send. This must be an subclass instance of
            :class:`~rembus.protocol.RembusMsg`
            (e.g., :class:`~rembus.protocol.RpcReqMsg`,
            :class:`~rembus.protocol.PubSubMsg`, etc.).
        """

    async def _send(self, payload: bytes | str) -> Any:
        if self.socket is not None:
            await self.socket.send(payload)

    def _qos_send(self, msgid: int, msg: rp.PubSubMsg) -> Any:
        """Send a pubsub message and wait for the ack."""
        task = asyncio.create_task(self.send(msg))
        futreq = FutureResponse(task, msg.flags & rp.QOS2 == rp.QOS2)
        self.outreq[msgid] = futreq
        return futreq

    async def deliver_with_ack(self, msg: rp.PubSubMsg):
        """Deliver a QOS1/QOS2 pubsub message to this twin, retrying
        until a full Ack/Ack2 handshake completes (or retries are
        exhausted).

        This mirrors the retry/ack-wait logic that :meth:`_qos_publish`
        performs for the publisher->broker hop, applied here to the
        broker->subscriber hop performed by the broker's fan-out.
        """
        max_retries = self.router.config.send_retries
        retries = 0
        while True:
            retries += 1
            try:
                futreq = self._qos_send(msg.id, msg)
                async with async_timeout.timeout(
                    self.router.config.ack_timeout
                ):
                    done = await futreq.future
                if done:
                    return
            except TimeoutError as e:
                if retries > max_retries:
                    raise rp.RembusTimeout() from e

    async def _send_message(
        self, builder: Callable, data: Any = None, reqid: int | None = None
    ) -> Any:
        """Send a message and wait for a response."""
        if reqid is None:
            reqid = rp.msgid()
        req = builder(reqid)
        req.twin = self
        task = None
        if self.isbroker() and self.isopen():
            await self._router.inbox.put(req)
        elif self.socket is None:
            raise rp.RembusConnectionClosed()
        else:
            task = asyncio.create_task(self.send(req))

        futreq = FutureResponse(task, data)
        self.outreq[reqid] = futreq
        return futreq

    def send_task(self, msg: rp.RpcReqMsg) -> Any:
        """
        Send an RPC request and return a future representing its response.

        This method schedules :meth:`send` as an asyncio task and registers
        the outgoing request so that the corresponding response can be
        matched using the message identifier.

        Parameters
        ----------
        msg : :class:`rembus.protocol.RpcReqMsg`
            The RPC request message to send.

        Returns
        -------
        FutureResponse
            An awaitable object that resolves when the response for the
            given message is received.
        """
        task = asyncio.create_task(self.send(msg))
        futreq = FutureResponse(task, msg.data)
        self.outreq[msg.id] = futreq
        return futreq

    async def wait_response(self, futreq):
        """Wait for a response or a Timeout"""
        try:
            async with async_timeout.timeout(
                self.router.config.request_timeout
            ):
                return await futreq.future
        except TimeoutError as e:
            raise rp.RembusTimeout() from e

    def mesh_meta(self) -> dict:
        """
        Return the protocol->port map this twin advertises for mesh
        network topology discovery.

        Empty when the component is not also listening for downstream
        connections (i.e. is not eligible to become a broker).
        """
        port = self.router.wsport
        if port:
            return {self.router.wsprotocol: port}

        return {}

    def _has_private_key(self) -> bool:
        try:
            rp.load_private_key(self.uid.id)
            return True
        except OSError:
            return False

    async def login(self):
        """
        Perform the login handshake with the remote peer.

        The method first sends an :class:`~rembus.protocol.IdentityMsg`
        identifying the component. If the remote peer replies with a
        challenge, the challenge is signed using the component’s private
        key and an :class:`~rembus.protocol.AttestationMsg` is sent to
        complete the authentication process.

        If no challenge is returned, the connection proceeds in *free mode*
        (unauthenticated access).

        On success, the peer's final response carries its own mesh exports
        view (see :meth:`rembus.router.Router.get_topics`), applied locally
        with :meth:`rembus.router.Router.update_tables` so this twin can
        immediately route towards topics the peer already knows about,
        without waiting for individual admin commands to propagate.

        Raises
        ------
        RembusError
            If the authentication exchange fails.
        RembusTimeout
            If the remote peer does not respond within the expected time.
        """
        if self.router.authenticated and self._has_private_key():
            # The router sends the challenge without waiting for an
            # Identity message.
            response = await self.wait_response(self._challenge_fut)
            reqid = rp.CONNECTION_ID
        else:
            futreq = await self._send_message(
                lambda id: rp.IdentityMsg(
                    id=id, cid=self.uid.id, meta=self.mesh_meta()
                )
            )
            reqid = None
            if self._challenge_fut is None:
                response = await self.wait_response(futreq)
            else:
                # An authenticated router sends the challenge on connect
                # and defers the Identity response until the attestation.
                await asyncio.wait(
                    [futreq.future, self._challenge_fut.future],
                    timeout=self.router.config.request_timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not (
                    futreq.future.done() or self._challenge_fut.future.done()
                ):
                    raise rp.RembusTimeout()
                if futreq.future.done():
                    response = futreq.future.result()
                elif self._has_private_key():
                    response = self._challenge_fut.future.result()
                    reqid = rp.CONNECTION_ID
                else:
                    # Not provisioned: ignore the challenge, the router may
                    # accept the identity anyway (e.g. loopback).
                    response = await self.wait_response(futreq)
        challenge = response_data(response)
        if isinstance(challenge, bytes | str):
            if isinstance(challenge, str):
                challenge = base64.b64decode(challenge)

            plain = [bytes(challenge), self.uid.id]
            message = cbor2.dumps(plain)
            try:
                privatekey = rp.load_private_key(self.uid.id)
            except OSError as e:
                raise rp.RembusAuthError(
                    rp.STS_GENERIC_ERROR, "missing private key"
                ) from e
            if isinstance(privatekey, rsa.RSAPrivateKey):
                signature: bytes = privatekey.sign(
                    message, padding.PKCS1v15(), hashes.SHA256()
                )
            elif isinstance(privatekey, ec.EllipticCurvePrivateKey):
                signature: bytes = privatekey.sign(
                    message, ec.ECDSA(hashes.SHA256())
                )

            futreq = await self._send_message(
                lambda id: rp.AttestationMsg(
                    id=id,
                    cid=self.uid.id,
                    signature=bytes_to_b64(signature, self.enc),
                    meta=self.mesh_meta(),
                ),
                reqid=reqid,
            )
            response = await self.wait_response(futreq)
            try:
                exports = response_data(response)
            except rp.RembusError as e:
                raise rp.RembusAuthError(e.status, e.message) from e
            self.router.update_tables(self, exports)
        else:
            logger.debug("[%s]: free mode access", self)
            # In free mode, the identity response already carries the
            # peer's exports view (see Router._auth_identity), applied
            # the same way as the attestation response (see
            # Router.update_tables) so this twin can immediately route
            # towards topics the peer already knows about.
            self.router.update_tables(self, challenge)

    async def _publish(self, torouter: bool, topic: str, *data: Any, **kwargs):
        slot = kwargs.get("slot", None)
        qos = kwargs.get("qos", rp.QOS0) & rp.QOS2
        if qos == rp.QOS0:
            msg = rp.PubSubMsg(topic=topic, data=data, slot=slot)
            msg.twin = self
            # if self.isbroker() and self.isopen():
            if torouter:
                await self._router.inbox.put(msg)
            elif self.socket is None:
                raise rp.RembusConnectionClosed()
            else:
                await self.send(msg)
        else:
            await self._qos_publish(topic, data, qos, slot)

        return None


    async def publish(self, topic: str, *data: Any, **kwargs):
        """
        Publish a message to a topic.

        Parameters
        ----------
        topic : str
            The name of the topic to publish to.
        *data : Any
            Positional payload values to include in the published message.
            These are delivered to subscribers as the message content.
        **kwargs : Any
            Optional keyword arguments controlling publication behavior
            (e.g., QoS level, slot, or other transport-specific options).

        Notes
        -----
        The message is sent asynchronously and does not wait for delivery
        acknowledgment unless explicitly configured (e.g., via QoS settings).
        """
        torouter = self.isbroker() and self.isopen()
        await self._publish(torouter, topic, *data, **kwargs)
        return None

    async def torouter(self, topic: str, *data: Any, **kwargs):
        """
        Publish a message directly to this twin's own router inbox.

        Unlike :meth:`publish`, this always takes the in-process
        delivery path (as if ``isbroker() and isopen()`` were true),
        regardless of whether any other twin is currently connected to
        this twin's router. This is useful for a "hub" `ReplTwin` that
        other components reference as their ``ctx`` (see
        ``Twin.inject``) but that has no connected peers of its own:
        normally such a twin can never satisfy ``isopen()`` (which
        requires at least one other open twin on the same router), so
        `publish` always raises `RembusConnectionClosed` even though
        local subscribers registered directly on this twin (e.g. via
        `subscribe`) are ready to receive the message.

        Parameters
        ----------
        topic : str
            The name of the topic to publish to.
        *data : Any
            Positional payload values to include in the published
            message, delivered to subscribers as the message content.
        **kwargs : Any
            Optional keyword arguments controlling publication
            behavior (e.g., QoS level, slot).
        """
        await self._publish(True, topic, *data, **kwargs)
        return None

    async def put(self, topic: str, *args: Any, **kwargs):
        """
        Publish a message to a topic namespaced with the component ID.

        This method automatically prefixes the given `topic` with the
        component's name, so that the message is sent to a
        topic unique to this component.

        Parameters
        ----------
        topic : str
            The topic name (without the component prefix) to publish to.
        *args : Any
            Positional payload values to include in the message.
        **kwargs : Any
            Optional keyword arguments passed to :meth:`publish`,
            such as QoS, slot, or other transport-specific options.

        Notes
        -----
        This is a convenience wrapper around :meth:`publish` and is
        useful for sending messages scoped to this component.
        """
        await self.publish(self.rid + "/" + topic, *args, **kwargs)

    async def _qos_publish(
        self,
        topic: str,
        data: tuple,
        qos: rp.UInt8,  # type: ignore[valid-type]
        slot: int | None,
    ):
        done = False
        max_retries = self.router.config.send_retries
        retries = 0
        if slot is None:
            reqid = rp.msgid()
        else:
            reqid = rp.msgid_slot(slot)

        while True:
            retries += 1
            try:
                futreq = self._qos_send(
                    reqid,
                    rp.PubSubMsg(
                        id=reqid, topic=topic, data=data, flags=qos, slot=slot
                    ),
                )
                async with async_timeout.timeout(
                    self.router.config.ack_timeout
                ):
                    done = await futreq.future
                if done:
                    break
            except TimeoutError as e:
                if retries > max_retries:
                    raise rp.RembusTimeout() from e

    async def broker_setting(self, command: str, args: dict[str, Any]):
        """
        Send a broker configuration command and wait for a response.

        This method sends an administrative message targeting the broker.
        The `command` specifies the action, and `args` provides any additional
        parameters required by the specific command.

        Parameters
        ----------
        command : str
            The broker command to execute (e.g., "reactive", "unreactive").
        args : dict[str, Any]
            Additional key-value parameters to include with the command.

        Returns
        -------
        Any
            The broker's response data, decoded from the admin message.

        Raises
        ------
        RembusError
            If the broker returns an error response.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        data = {rp.COMMAND: command} | args
        futreq = await self._send_message(
            lambda id: rp.AdminMsg(id=id, topic=rp.BROKER_CONFIG, data=data)
        )
        response = await self.wait_response(futreq)
        return response_data(response)

    async def setting(
        self, topic: str, command: str, args: dict[str, Any] | None = None
    ):
        """
        Send a configuration command for a specific topic and await
        the response.

        This method allows sending an administrative or configuration
        command targeting a particular topic. The `command` specifies
        the action to perform, while `args` can include additional
        parameters required by the command.

        Parameters
        ----------
        topic : str
            The topic to which the configuration command applies.
        command : str
            The command to execute (e.g., "expose", "subscribe").
        args : dict[str, Any]
            Additional key-value parameters to include with the command.

        Returns
        -------
        Any
            The broker's response data, decoded from the admin message.

        Raises
        ------
        RembusError
            If the broker returns an error response.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        if self.socket:
            if args:
                data = {rp.COMMAND: command} | args
            else:
                data = {rp.COMMAND: command}

            futreq = await self._send_message(
                lambda id: rp.AdminMsg(id=id, topic=topic, data=data)
            )
            response = await self.wait_response(futreq)
            return response_data(response)

    async def rpc(self, topic: str, *args: Any):
        """
        Send a Remote Procedure Call (RPC) request to a specific topic.

        This method constructs and sends an RPC request with the given
        `topic` and optional positional arguments. The request
        expects a response.

        Parameters
        ----------
        topic : str
            The name of the RPC method to invoke.
        *args : Any
            Optional positional arguments to include in the RPC request.

        Returns
        -------
        FutureResponse
            A future-like object representing the pending RPC response.

        Raises
        ------
        RembusError
            If the RPC call results in an error response.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        data = rp.df2tag(args)
        futreq = await self._send_message(
            lambda id: rp.RpcReqMsg(id=id, topic=topic, data=data)
        )
        response = await self.wait_response(futreq)
        return response_data(response)

    async def direct(self, target: str, topic: str, *args: Any):
        """
        Send a direct RPC request to a specific target component.

        This method sends a Remote Procedure Call (RPC) to a single
        component identified by `target`. The `topic` specifies the
        RPC method or event, and optional positional arguments are
        passed as parameters to the request.

        Parameters
        ----------
        target : str
            The component name of the node receiving the RPC.
        topic : str
            The RPC method to invoke on the target.
        *args : Any
            Optional positional arguments to include in the RPC request.

        Returns
        -------
        FutureResponse
            A future-like object representing the pending response
            from the target.

        Raises
        ------
        RembusError
            If the target returns an error response.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        data = rp.df2tag(args)
        futreq = await self._send_message(
            lambda id: rp.RpcReqMsg(
                id=id, topic=topic, target=target, data=data
            )
        )
        response = await self.wait_response(futreq)
        return response_data(response)

    async def _pin_exchange(
        self, msg_cls, cid: str, pin: str, pubkey: bytes, scheme: int
    ):
        """Run the two-step Register/Rekey exchange and return the response.

        The challenge request (empty pin) yields a nonce; the proof request
        carries SHA256(CBOR([pin, cid, nonce, pubkey, type])).
        """
        isjson = self.enc == rp.JSON
        empty = "" if isjson else b""
        futreq = await self._send_message(
            lambda id: msg_cls(id=id, cid=cid, pin=empty, pubkey=empty, type=0)
        )
        response = await self.wait_response(futreq)
        if response.status != rp.STS_CHALLENGE:
            return response
        nonce = response.data
        if isinstance(nonce, str):
            nonce = base64.b64decode(nonce)

        proof = rp.pin_proof(pin, cid, nonce, pubkey, scheme)
        if isjson:
            proof = base64.b64encode(proof).decode("utf-8")
            pubkey = base64.b64encode(pubkey).decode("utf-8")
        futreq = await self._send_message(
            lambda id: msg_cls(
                id=id, cid=cid, pin=proof, pubkey=pubkey, type=scheme
            )
        )
        return await self.wait_response(futreq)

    async def register(
        self,
        rid: str,
        pin: str,
        scheme: int = rp.SIG_RSA,
        opaque: bool = False,
    ):
        """
        Provision a new component with the specified identifier.

        This method registers a component in the Rembus system by
        associating it with a unique component name (`rid`) and a
        secret (`pin`) for authentication. A cryptographic key pair is generated
        according to the specified `scheme` and the public key is
        sent to the broker for registration.

        Parameters
        ----------
        rid : str
            The unique identifier for the component to register.
        pin : str
            A PIN code used for component authentication. It is not sent
            on the wire: the broker receives
            ``SHA256(CBOR([pin, cid, nonce, pubkey, type]))``.
        scheme : int, optional
            The cryptographic signature scheme to use for key generation.
            Supported values are:
            - `rp.SIG_RSA` (default)
            - `rp.SIG_ECDSA`
        opaque : bool, optional
            Prove the knowledge of the tenant pin with an OPAQUE login
            (RFC 9807) instead of the pin proof. The broker must hold an
            OPAQUE record for the tenant (see ``rembus-secure``).

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the broker rejects the registration.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        if scheme == rp.SIG_RSA:
            privkey = rp.rsa_private_key()
        else:
            privkey = rp.ecdsa_private_key()

        pubkey = rp.pem_public_key(privkey)
        if opaque:
            await self._opaque_register(rid, pin, scheme, pubkey)
            rp.save_private_key(rid, privkey)
            return None

        response = await self._pin_exchange(
            rp.RegisterMsg, rid, pin, pubkey, scheme
        )
        response_data(response)

        logger.debug("cid %s registered", rid)
        rp.save_private_key(rid, privkey)
        return None

    async def _opaque_register(
        self,
        rid: str,
        pin: str,
        scheme: int,
        pubkey: bytes,
        op: int = rp.OPAQUE_OP_REGISTER,
    ):
        """Register (or rekey, `op` 2) `pubkey` authorized by an OPAQUE login
        to the tenant."""
        # pylint: disable-next=import-outside-toplevel
        import opaque_ke_py as ok

        # pylint: disable-next=import-outside-toplevel
        from . import opaque

        password = pin.encode()
        start = ok.client_login_start(password)
        futreq = await self._send_message(
            lambda id: rp.OpaqueMsg(
                id=id,
                cid=rid,
                stage=rp.OPAQUE_START,
                data=bytes_to_b64(start.get_message(), self.enc),
                op=op,
            )
        )
        response = await self.wait_response(futreq)
        reply = response_data(response)
        if isinstance(reply, str):
            reply = base64.b64decode(reply)

        try:
            finish = ok.client_login_finish(
                password, start.get_state(), bytes(reply)
            )
        except Exception as e:  # pylint: disable=broad-exception-caught
            raise rp.RembusError(
                rp.STS_GENERIC_ERROR, "wrong tenant/pin"
            ) from e

        mac = opaque.key_mac(
            finish.get_session_key(), rid, scheme, pubkey, op
        )
        futreq = await self._send_message(
            lambda id: rp.OpaqueMsg(
                id=id,
                cid=rid,
                stage=rp.OPAQUE_FINISH,
                data=bytes_to_b64(finish.get_message(), self.enc),
                pubkey=bytes_to_b64(pubkey, self.enc),
                type=scheme,
                mac=bytes_to_b64(mac, self.enc),
                op=op,
            )
        )
        response = await self.wait_response(futreq)
        response_data(response)
        logger.debug("cid %s opaque op %s done", rid, op)

    async def rekey(
        self, pin: str, scheme: int = rp.SIG_RSA, opaque: bool = False
    ):
        """
        Replace the key pair of the current (authenticated) component.

        A new key pair is generated according to `scheme` and the new public
        key is sent to the broker in a Rekey packet. The local private key is
        replaced only after the broker accepts the new key; on failure the
        old key pair remains in use. The current connection stays open and
        the new key is used from the next authentication.

        Parameters
        ----------
        pin : str
            The secret of the component tenant (not sent on the wire).
        scheme : int, optional
            `rp.SIG_RSA` (default) or `rp.SIG_ECDSA`.
        opaque : bool, optional
            Authorize the new key with an OPAQUE login (`Opaque` packet,
            `op` 2) instead of the pin proof. The tenant must have an OPAQUE
            record.

        Raises
        ------
        RembusError
            If the broker rejects the Rekey (for example unregistered
            component, wrong pin, invalid key or unauthenticated session).
        RembusTimeout
            If no response is received within the configured timeout.
        """
        if scheme == rp.SIG_RSA:
            privkey = rp.rsa_private_key()
        else:
            privkey = rp.ecdsa_private_key()

        pubkey = rp.pem_public_key(privkey)
        if opaque:
            await self._opaque_register(
                self.rid, pin, scheme, pubkey, rp.OPAQUE_OP_REKEY
            )
        else:
            response = await self._pin_exchange(
                rp.RekeyMsg, self.rid, pin, pubkey, scheme
            )
            response_data(response)

        rp.save_private_key(self.rid, privkey)
        logger.debug("cid %s rekeyed", self.rid)
        return None

    async def unregister(self):
        """
        Unregister and unprovision the current component.

        This method removes the component's registration from the Rembus
        broker and deletes any associated public key. After calling this
        method, the component loses its provisioned privileges; other
        components may then connect using the same identifier.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the broker rejects the unregistration request.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        futreq = await self._send_message(lambda id: rp.UnregisterMsg(id=id))
        response = await self.wait_response(futreq)
        with suppress(FileNotFoundError):
            os.remove(os.path.join(rs.rembus_dir(), self.uid.id, ".secret"))
        return response_data(response)

    async def reactive(self, msg_from: float | None = None):
        """
        Enable reactive mode for the component.

        In reactive mode, the component receives messages published on topics
        it has subscribed to.

        Parameters
        ----------
        msg_from : float, optional
            Upper bound (nanoseconds look-back, or ``LastReceived``) of the
            window of stored messages replayed to the component. When omitted
            the broker applies its default window.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the broker rejects the reactive request.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        if self.socket:
            # Guard on having an actual upstream link rather than
            # `isclient`: a mesh node (isserver=True) still owns an
            # upstream connection to its parent broker and must be able
            # to request reactive delivery on it, exactly like any plain
            # client twin.
            args: dict[str, Any] = {"status": True}
            if msg_from is not None:
                args[rp.MSG_FROM] = float(msg_from)
            await self.broker_setting("reactive", args)
        return self

    async def unreactive(self):
        """
        Disable reactive mode for the component.

        In unreactive mode, the component stops receiving messages published
        on topics it has subscribed to. This effectively pauses automatic
        message delivery, though the component can still publish messages or
        query the broker directly.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the broker rejects the unreactive request.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        await self.broker_setting("reactive", {"status": False})
        return self

    async def setup(self) -> bool:
        """
        Resynchronize this twin's mesh routing state with its upstream
        broker.

        Sends the explicit ``SETUP_CMD`` admin command carrying this
        node's full set of currently-exposed/subscribed topics (see
        :meth:`rembus.router.Router.local_exports`), instead of relying
        on the individual ``expose``/``subscribe`` commands that
        originally registered them. Used after a reconnection (see
        :meth:`_reconnect`), since the broker may have lost all prior
        incremental state for this specific link; a successful setup
        also re-enables reactive delivery on the link (see
        :func:`rembus.admin.admin_command`).

        Returns
        -------
        bool
            `True` if the broker acknowledged the resync, `False` if
            there is no active upstream connection to resync with.

        Raises
        ------
        RembusError
            If the broker rejects the setup request.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        if not self.socket:
            return False

        exposers, subscribers = self.router.local_exports()
        await self.broker_setting(
            rp.SETUP_CMD,
            {
                "exposers": exposers,
                "subscribers": subscribers,
                # replay window of each subscription
                rp.MSG_FROM: {
                    topic: self.router.local_subscriber[topic]
                    for topic in subscribers
                },
            },
        )
        return True

    async def private_topic(self, topic: str):
        """
        Mark a topic as private.

        This sets the specified `topic` to private, restricting access
        so that only authorized components can publish or subscribe to it.
        The component must have administrative privileges to change the privacy
        level of a topic.

        Parameters
        ----------
        topic : str
            The name of the topic to set as private.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the broker rejects the request or the component lacks privileges.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        await self.setting(topic, rp.PRIVATE_TOPIC_CMD)

    async def public_topic(self, topic: str):
        """
        Mark a topic as public.

        This sets the specified `topic` to public, allowing any component
        to publish or subscribe to it. The component must have administrative
        privileges to change the privacy level of a topic.

        Parameters
        ----------
        topic : str
            The name of the topic to set as public.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the broker rejects the request or the component lacks privileges.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        await self.setting(topic, rp.PUBLIC_TOPIC_CMD)

    async def authorize(self, component: str, topic: str):
        """
        Grant a component access to a private topic.

        This method authorizes the specified `component` to publish or subscribe
        to the private `topic`. The calling component must have administrative
        privileges to grant access.

        Parameters
        ----------
        component : str
            The identifier of the component to authorize.
        topic : str
            The name of the private topic for which access is granted.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the broker rejects the authorization or the caller lacks privileges.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        await self.setting(topic, rp.AUTHORIZE_CMD, {rp.CID: component})

    async def unauthorize(self, component: str, topic: str):
        """
        Revoke a component's access to a private topic.

        This method removes the specified `component`'s permission to publish or
        subscribe to the private `topic`. The calling component must have
        administrative privileges to revoke access.

        Parameters
        ----------
        component : str
            The identifier of the component whose access is being revoked.
        topic : str
            The name of the private topic from which access is removed.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the broker rejects the revocation or the caller lacks privileges.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        await self.setting(topic, rp.UNAUTHORIZE_CMD, {rp.CID: component})

    async def subscribe(
        self,
        fn: Callable[..., Any],
        msgfrom: float = rp.Now,
        topic: Optional[str] = None,
    ):
        """
        Subscribe a callback function to a topic to receive published messages.

        The callback `fn` will be invoked for each message published to the
        specified `topic`. Messages published before the subscription can
        optionally be ignored using the `msgfrom` parameter.

        Parameters
        ----------
        fn : Callable[..., Any]
            The function to be called for each received message. The function
            should accept a single argument containing the message payload.
        msgfrom : float, optional
            A timestamp in nanoseconds specifying the earliest message to
            deliver upon subscription. The default `rp.Now` starts from the
            moment of subscription, ignoring previously published messages.
        topic : str, optional
            The topic to subscribe to. If `None`, the callback function's name
            (`fn.__name__`) is used as the topic identifier.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the subscription request is rejected by the broker or fails due
            to an internal error.
        RembusTimeout
            If no response is received within the configured timeout.
        """
        if topic is None:
            topic = fn.__name__

        if self.isbroker():
            if isinstance(self._router, KeySpaceRouter):
                await self._router.subscribe_handler(self, topic)
        else:
            await self.setting(topic, rp.SUBSCRIBE_CMD, {"msg_from": msgfrom})

        self.router.handler[topic] = fn
        self.router.local_subscriber[topic] = msgfrom
        return self

    async def unsubscribe(self, fn: Callable[..., Any] | str):
        """
        Unsubscribe a callback function or topic name from receiving messages.

        This removes a previously registered subscription. If a function is given,
        it will be unsubscribed from the topic it was originally subscribed to.
        If a topic name (string) is provided, all callbacks subscribed to that topic
        will be removed.

        Parameters
        ----------
        fn : Callable[..., Any] or str
            The callback function to remove from its topic subscription, or the
            topic name to remove all subscriptions for.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If the unsubscription fails due to a broker error or internal failure.
        RembusTimeout
            If the broker does not respond within the configured timeout.
        """
        if isinstance(fn, str):
            topic = fn
        else:
            topic = fn.__name__

        if self.isbroker():
            if isinstance(self._router, KeySpaceRouter):
                await self._router.unsubscribe_handler(self, topic)
        else:
            await self.setting(topic, rp.UNSUBSCRIBE_CMD)

        self.router.handler.pop(topic, None)
        self.router.local_subscriber.pop(topic, None)
        return self

    async def expose(self, fn: Callable[..., Any], topic: Optional[str] = None):
        """
        Expose a function as a remote procedure call (RPC) handler.

        Once exposed, the function can be called remotely by other components
        through the Rembus messaging system. The `topic` identifies the RPC
        endpoint.
        If `topic` is not provided, the function's name (`fn.__name__`)
        is used as the topic name.

        Parameters
        ----------
        fn : Callable[..., Any]
            The function to expose as an RPC handler. The function should accept
            arguments corresponding to the RPC request parameters.
        topic : str, optional
            The RPC topic name under which the function is exposed. Defaults to
            the function's name if not specified.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If exposing the function fails due to an internal error.
        RembusTimeout
            If the broker does not acknowledge the RPC exposure within the
            configured timeout.
        """
        if topic is None:
            topic = fn.__name__

        self.router.handler[topic] = fn
        await self.setting(topic, rp.EXPOSE_CMD)

    async def unexpose(
        self, fn: Callable[..., Any] | str, topic: Optional[str] = None
    ):
        """
        Remove a previously exposed function from being a remote procedure call (RPC) handler.

        After calling this method, the function will no longer be callable remotely
        through the Rembus messaging system. The topic identifies the RPC endpoint;
        if not provided, the function's name (`fn.__name__`) is used.

        Parameters
        ----------
        fn : Callable[..., Any] | str
            The function or function name to unexpose as an RPC handler.
        topic : str, optional
            The RPC topic name under which the function was previously exposed.
            Defaults to the function's name if not specified.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If unexposing the function fails due to an internal error.
        RembusTimeout
            If the broker does not acknowledge the RPC removal within the configured timeout.
        """
        if isinstance(fn, str):
            topic = fn
        else:
            topic = fn.__name__

        self.router.handler.pop(topic, None)
        await self.setting(topic, rp.UNEXPOSE_CMD)

    async def close(self):
        """
        Close the connection to the Rembus broker and clean up associated
        resources.

        After calling this method, the component will no longer send or receive
        messages until it reconnects. All pending subscriptions and RPC handlers
        will remain registered on the broker, but the local connection state is
        reset.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If an error occurs while closing the connection.
        """
        self.handler["phase"] = lambda: "CLOSED"
        await self.shutdown()
        await asyncio.sleep(0)  # let loop drain tasks

    async def wait(
        self, timeout: float | None = None, signal_handler: bool = True
    ):
        """
        Start the event loop to process incoming Rembus messages.

        This method runs the twin's main loop, receiving and dispatching
        messages to the appropriate subscriptions and RPC handlers. The loop
        continues until the connection is closed or an optional timeout expires.

        Parameters
        ----------
        timeout : float | None, optional
            Maximum time in seconds to wait before stopping the loop.
            If `None` (default), the loop runs indefinitely until manually
            stopped.
        signal_handler : bool, optional
            Whether to enable handling of OS signals (e.g., SIGINT) to
            gracefully
            terminate the loop. Defaults to `True`.

        Returns
        -------
        None

        Raises
        ------
        RembusError
            If an internal error occurs while processing messages.
        RembusTimeout
            If the loop times out while waiting for messages (only if `timeout`
            is set).
        """
        if not self.isbroker() and self.handler["phase"]() != "RECONNECTING":
            await self.reactive()
        if self._supervisor_task is not None:
            try:
                if signal_handler:
                    self.register_shutdown()
                await asyncio.wait([self._supervisor_task], timeout=timeout)
            finally:
                # The supervisor task may complete as soon as its inner
                # task finishes, which can happen before the shutdown
                # triggered by a signal handler has run its full cleanup
                # (e.g. closing the database). Wait for it to finish so
                # resources are released before returning.
                if (
                    self._signal_shutdown_task is not None
                    and not self._signal_shutdown_task.done()
                ):
                    with suppress(asyncio.CancelledError):
                        await self._signal_shutdown_task
                await self.shutdown()


class ReplTwin(Twin):
    """
    A ReplTwin represents a virtual Rembus component that acts as a broker.

    Unlike a standard Twin, which connects a component to a Rembus broker,
    a ReplTwin simulates a broker itself.

    Attributes
    ----------
    Inherits all attributes and methods from :class:`Twin`.
    """

    def __init__(
        self,
        uid: RbURL,
        router: Supervised,
        isclient: bool = True,
        enc: int = rp.CBOR,
    ):
        super().__init__(uid, router, isclient, enc)

    def isbroker(self) -> bool:
        """Check if twin is a REPL"""
        return True

    def isopen(self) -> bool:
        """Check if the connection is open."""
        return any([t.isopen() for t in self.router.twins.values()])

    async def send(self, msg: rp.RembusMsg):
        """No-op send for REPL twin."""


class WsTwin(Twin):
    """
    A WsTwin represents a Rembus component communicating over WebSocket.

    This class wraps a :class:`Twin` with WebSocket transport.

    Attributes
    ----------
    Inherits all attributes and methods from :class:`Twin`.
    """

    def __init__(
        self,
        uid: RbURL,
        router: Supervised,
        isclient: bool = True,
        enc: int = rp.CBOR,
    ):
        super().__init__(uid, router, isclient, enc)

    def isbroker(self) -> bool:
        """
        Check whether this Twin represents a broker.

        Returns
        -------
        bool
            Always False for WsTwin, as it represents a connected component,
            not a broker.
        """
        return False

    def isopen(self) -> bool:
        """
        Check if the WebSocket connection is currently open.

        Returns
        -------
        bool
            True if the WebSocket connection is open; False if the socket
            is not connected or has not been initialized.
        """
        if self.socket is None:
            return False

        return self.socket.state == websockets.State.OPEN

    async def connect(self):
        """
        Establish a WebSocket connection to the Rembus broker.

        This method handles SSL if the URL scheme is `wss`, sets up the
        receiver task, and performs login if the Twin has a registered name.

        Raises
        ------
        RembusError
            If login fails after connecting to the broker.
        """
        error: Exception | None = None
        for endpoint in [self.uid, *self.failovers]:
            ssl_context = None
            if endpoint.protocol == "wss":
                ssl_context = get_ssl_context(
                    client_cert=os.getenv("REMBUS_CLIENT_CERT"),
                    client_key=os.getenv("REMBUS_CLIENT_KEY"),
                )
            try:
                self.socket = await websockets.connect(
                    endpoint.netlink,
                    ping_interval=self.router.config.ws_ping_interval,
                    # per-frame limit only; the reassembled message is not
                    # bounded
                    max_size=(None, self.router.config.max_ws_frame),
                    ssl=ssl_context,
                )
                break
            except Exception as e:  # pylint: disable=broad-exception-caught
                logger.info("[%s] connect to %s: %s", self, endpoint, e)
                error = e
        else:
            raise error
        self.handler["phase"] = lambda: "CONNECTING"
        if self.uid.hasname:
            # Registered before the receiver starts: the router sends the
            # challenge as soon as the connection is accepted.
            self._challenge_fut = FutureResponse(None)
            self.outreq[rp.CONNECTION_ID] = self._challenge_fut
        self.receiver = asyncio.create_task(self.twin_receiver())

        if self.uid.hasname:
            try:
                await self.login()
            except Exception as e:
                await self.close()
                if isinstance(e, rp.RembusAuthError):
                    raise rp.RembusAuthError(
                        rp.STS_GENERIC_ERROR, "login failed"
                    ) from e
                raise rp.RembusError(rp.STS_GENERIC_ERROR, "login failed") from e

        self.handler["phase"] = lambda: "CONNECTED"

    async def send(self, msg: rp.RembusMsg):
        """
        Send a Rembus message over the WebSocket connection.

        Parameters
        ----------
        msg : rp.RembusMsg

        Notes
        -----
        Any exceptions during sending are logged as errors but not raised.
        """
        pkt = msg.to_payload(self.enc)
        await self._send(pkt)

    async def _close_socket(self):
        if self.socket:
            if self.overwritten:
                await self.socket.close(
                    rp.WS_CLOSE_OVERWRITTEN, "overwritten"
                )
            else:
                await self.socket.close()

        self.socket = None


class MqttTwin(Twin):
    """
    An MqttTwin represents a Rembus component communicating over MQTT.

    This class wraps a Twin with MQTT transport, allowing the component
    to act as a publisher or subscriber connected to a MQTT broker.

    Attributes
    ----------
    Inherits all attributes and methods from :class:`Twin`.
    """

    def __init__(
        self,
        uid: RbURL,
        router: Supervised,
        isclient: bool = True,
        enc: int = rp.CBOR,
    ):
        super().__init__(uid, router, isclient, enc)
        self.queue = asyncio.Queue(maxsize=10000)
        # Wildcard topic subscriptions: topic pattern -> (regex, callback).
        self.patterns: dict[str, Any] = {}
        self.workers = []

    @property
    def ismqtt(self):
        return True

    def isbroker(self) -> bool:
        """Always False for the MqttTwin subclass."""
        return False

    async def subscribe(
        self,
        fn: Callable[..., Any],
        msgfrom: float = rp.Now,
        topic: Optional[str] = None,
    ):
        """
        Subscribe a callback function to a topic to receive published messages.

        Unlike the base :class:`Twin` implementation, MQTT subscriptions do
        not go through the broker's ``SUBSCRIBE_CMD`` admin handshake: the
        MQTT client already subscribes to every topic (see :meth:`on_connect`)
        and messages are dispatched locally based on the registered handler.

        Parameters
        ----------
        fn : Callable[..., Any]
            The function to be called for each received message.
        msgfrom : float, optional
            Unused for MQTT transport, kept for API compatibility.
        topic : str, optional
            The topic to subscribe to. If `None`, `fn.__name__` is used.
            May contain wildcards: `*` matches a single path segment and
            `**` matches zero or more segments (e.g. `"foo/*/device"` or
            `"**/telemetry"`). When a wildcard topic matches, `fn` is
            invoked as `fn(topic, *payload)`, with the originating topic
            as the first argument.

        Returns
        -------
        MqttTwin
            self, to allow chaining.
        """
        if topic is None:
            topic = fn.__name__

        if "*" in topic:
            # Wildcard topic (e.g. "foo/*/device" or "**/telemetry"): match
            # against incoming topics with a compiled regex. The matched
            # callback is invoked with the originating topic as first
            # argument, followed by the message payload.
            self.patterns[topic] = (build_space_re(topic), fn)
        else:
            self.router.handler[topic] = fn

        return self

    async def unsubscribe(self, fn: Callable[..., Any] | str):
        """
        Unsubscribe a callback function or topic name from receiving messages.

        As with :meth:`subscribe`, no broker handshake is performed for MQTT
        transport; the local handler registration is simply removed.

        Parameters
        ----------
        fn : Callable[..., Any] or str
            The callback function to remove, or the topic name to remove.

        Returns
        -------
        MqttTwin
            self, to allow chaining.
        """
        topic = fn if isinstance(fn, str) else fn.__name__
        if topic in self.patterns:
            self.patterns.pop(topic, None)
        else:
            self.router.handler.pop(topic, None)
        return self

    def on_connect(self, client, flags, rc, properties):
        logger.debug("[MQTT] Connected to %s with result code %s", self.uid, rc)
        topic_filter = os.getenv("REMBUS_MQTT_TOPIC_FILTER", "#")
        topics = [t.strip() for t in topic_filter.split(",") if t.strip()]
        logger.debug(
            "[MQTT] Subscribing to %s with topics %s", self.uid, topics
        )
        self.workers = [asyncio.create_task(self.worker()) for _ in range(20)]
        subscriptions = [
            Subscription(topic, qos=1, no_local=True) for topic in topics
        ]
        client.subscribe(subscriptions)

    async def process_message(self, topic, payload):
        try:
            if not payload:
                # An empty payload is a message without arguments.
                args = []
            else:
                data = json.loads(payload)
                args = data if isinstance(data, list) else [data]
            msg = rp.PubSubMsg(topic=topic, data=args, from_mqtt=True)
            msg.twin = self
            if telemetry.ENABLED:
                telemetry.received(self, msg)
            await self._router.inbox.put(msg)

            if topic not in self.router.handler:
                # No exact-match subscriber: try wildcard patterns
                # (e.g. "foo/*/device", "**/telemetry").
                for regex, fn in self.patterns.values():
                    if regex.match(topic):
                        if self.router.shared is not None:

                            await get_response(
                                fn(
                                    topic,
                                    *args,
                                    ctx=self.router.shared,
                                    node=self
                                )
                            )
                        else:
                            await get_response(fn(topic, *args))
                        break
        except Exception as e:
            logger.error("[MQTT] topic %s: %s", topic, e)

    async def worker(self):
        """Worker task to process messages from MQTT."""
        while True:
            topic, payload = await self.queue.get()
            try:
                await self.process_message(topic, payload)
            finally:
                self.queue.task_done()

    async def on_message(self, client, topic, payload, qos, properties):
        """
        Handle incoming MQTT messages and route them to the router's inbox.

        This method is called automatically by the MQTT client whenever a
        message is received on a subscribed topic. It forwards the message
        payload to the appropriate router for processing.
        """
        try:
            self.queue.put_nowait((topic, payload))
        except asyncio.QueueFull:
            logger.error(
                "[MQTT] queue full, dropping message from topic %s", topic
            )

    async def connect(self):
        """
        Establish a connection to the configured MQTT broker.

        This method connects the MQTT client to the broker endpoint specified
        in the Twin configuration. After calling this, the Twin can publish
        and subscribe to topics over MQTT.
        """
        client = MQTTClient(self.uid.id)
        self.socket = client
        client.on_connect = self.on_connect
        client.on_message = self.on_message

        ssl_context = False
        if self.uid.protocol == "mqtts":
            # Mutual TLS: REMBUS_MQTT_CLIENT_CERT (chain PEM) and
            # REMBUS_MQTT_CLIENT_KEY (optional if the key is in the cert).
            ssl_context = get_ssl_context(
                client_cert=os.getenv("REMBUS_MQTT_CLIENT_CERT"),
                client_key=os.getenv("REMBUS_MQTT_CLIENT_KEY"),
            )

        await client.connect(
            self.uid.hostname, self.uid.port or 1883, ssl=ssl_context
        )

    async def reactive(self):
        """The MQTT protocol does not implemebnt the reactive command."""

    async def send(self, msg: rp.RembusMsg):
        """
        Send a Rembus message over MQTT.

        Only Pub/Sub messages (:class:`rp.PubSubMsg`) are supported
        on the MQTT transport. Attempting to send other message types
        will raise a :exc:`TypeError`.

        Parameters
        ----------
        msg : rp.RembusMsg
            The Rembus message to send. Must be an instance of
            :class:`rp.PubSubMsg`.
        """
        if isinstance(msg, rp.PubSubMsg):
            publish_kwargs = {}
            if not msg.data:
                # No arguments: publish an empty payload.
                payload = b""
            else:
                # A single item is sent as is, unless it is a list: it is
                # wrapped to be distinguished from a list of arguments.
                if len(msg.data) > 1:
                    data_to_send = msg.data
                elif isinstance(msg.data[0], (list, tuple)):
                    data_to_send = [msg.data[0]]
                else:
                    data_to_send = msg.data[0]
                payload = rp.json_dumps(data_to_send)
                # connect() uses the default MQTT v5 protocol.
                publish_kwargs["content_type"] = "application/json"
            self.socket.publish(msg.topic, payload, **publish_kwargs)

    def isopen(self) -> bool:
        """
        Check whether the MQTT connection is currently open.

        Returns
        -------
        bool
            True if the connection to the MQTT broker is active, False otherwise.
        """
        sts = False
        if self.socket is not None and self.socket.is_connected:
            sts = True
        return sts

    async def _close_socket(self):
        if self.socket:
            await self.socket.disconnect()

        self.socket = None
        await self.queue.join()

        for task in self.workers:
            task.cancel()

        await asyncio.gather(
            *self.workers,
            return_exceptions=True,
        )
