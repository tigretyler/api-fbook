"""
FBook Studio - Backend "Carretera Pura"
---------------------------------------

Servidor FastAPI diseñado para Render.com.

Concepto:
- El servidor NO guarda libros.
- El servidor NO usa base de datos.
- El servidor NO persiste historial.
- Solo enruta mensajes WebSocket entre clientes conectados.
- Recibe un libro, lo transmite inmediatamente y libera referencias.

Endpoint principal:
- WebSocket: /ws

Start command recomendado en Render:
    uvicorn api:app --host 0.0.0.0 --port $PORT
"""

import asyncio
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, ConfigDict, Field, ValidationError


APP_NAME = "FBook Studio Pure Road"
MAX_MESSAGE_BYTES = int(os.getenv("MAX_MESSAGE_BYTES", str(2 * 1024 * 1024)))  # 2 MB por defecto


class RoadEnvelope(BaseModel):
    """
    Modelo flexible del paquete que viaja por la carretera.

    Se permite extra='allow' para que versiones futuras del cliente puedan
    añadir campos sin romper el backend.
    """

    model_config = ConfigDict(extra="allow")

    type: str = Field(default="fbook.book")
    version: str = Field(default="1.0")
    sentAt: Optional[str] = None
    sourceClientId: Optional[str] = None
    book: Optional[Dict[str, Any]] = None
    fbookText: Optional[str] = None


class ConnectionManager:
    """
    Administrador de conexiones WebSocket.

    Importante:
    - Solo mantiene sockets activos.
    - No guarda libros.
    - No guarda historial.
    - Copia la lista de sockets en broadcast para evitar bloquear conexiones nuevas.
    """

    def __init__(self) -> None:
        self.active_connections: Set[WebSocket] = set()
        self.lock = asyncio.Lock()
        self.total_messages_routed = 0

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self.lock:
            self.active_connections.add(websocket)

    async def disconnect(self, websocket: WebSocket) -> None:
        async with self.lock:
            self.active_connections.discard(websocket)

    async def count(self) -> int:
        async with self.lock:
            return len(self.active_connections)

    async def broadcast(self, message: Dict[str, Any], sender: Optional[WebSocket] = None) -> None:
        """
        Envía el mensaje a todos los clientes conectados menos el emisor.

        Si quieres que el emisor también reciba su propio paquete en el panel
        de tráfico, elimina la condición `ws is not sender`.
        """

        async with self.lock:
            targets = [ws for ws in self.active_connections if ws is not sender]

        if not targets:
            return

        async def safe_send(ws: WebSocket) -> Optional[WebSocket]:
            try:
                await ws.send_json(message)
                return None
            except Exception:
                return ws

        broken_connections = await asyncio.gather(*(safe_send(ws) for ws in targets))

        async with self.lock:
            for broken in broken_connections:
                if broken is not None:
                    self.active_connections.discard(broken)

        self.total_messages_routed += 1


manager = ConnectionManager()

app = FastAPI(
    title=APP_NAME,
    version="1.0.0",
    description="Servidor WebSocket stateless para enrutar libros .fbook en tiempo real.",
)

# CORS:
# Para Electron realmente no es crítico como en navegador web normal,
# pero se deja activado para pruebas con clientes web.
allowed_origins_raw = os.getenv("ALLOWED_ORIGINS", "*")
allowed_origins = (
    ["*"]
    if allowed_origins_raw.strip() == "*"
    else [origin.strip() for origin in allowed_origins_raw.split(",") if origin.strip()]
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root() -> Dict[str, Any]:
    return {
        "name": APP_NAME,
        "status": "online",
        "mode": "pure-road-stateless",
        "websocket": "/ws",
        "activeConnections": await manager.count(),
        "messagesRouted": manager.total_messages_routed,
    }


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {
        "ok": True,
        "activeConnections": await manager.count(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.websocket("/ws")
async def websocket_road(websocket: WebSocket) -> None:
    """
    Carretera WebSocket.

    Flujo:
    1. Cliente se conecta.
    2. Cliente envía JSON con type='fbook.book'.
    3. Backend valida forma básica.
    4. Backend transmite a los demás clientes.
    5. Backend libera referencias locales.
    """

    await manager.connect(websocket)

    try:
        await websocket.send_json(
            {
                "type": "road.welcome",
                "message": "Conectado a FBook Pure Road",
                "serverTime": datetime.now(timezone.utc).isoformat(),
                "activeConnections": await manager.count(),
            }
        )

        while True:
            raw_text = await websocket.receive_text()

            if len(raw_text.encode("utf-8")) > MAX_MESSAGE_BYTES:
                await websocket.close(
                    code=status.WS_1009_MESSAGE_TOO_BIG,
                    reason="Mensaje demasiado grande para la carretera.",
                )
                break

            try:
                raw_json = json.loads(raw_text)
                envelope = RoadEnvelope.model_validate(raw_json)

                # Paquete saliente. No se persiste.
                outgoing = envelope.model_dump(mode="json", exclude_none=True)
                outgoing["serverRoutedAt"] = datetime.now(timezone.utc).isoformat()

                await manager.broadcast(outgoing, sender=websocket)

                # Liberación explícita de referencias pesadas.
                del raw_text
                del raw_json
                del envelope
                del outgoing

            except json.JSONDecodeError:
                await websocket.send_json(
                    {
                        "type": "road.error",
                        "message": "JSON inválido. La carretera solo acepta paquetes JSON.",
                    }
                )

            except ValidationError as exc:
                await websocket.send_json(
                    {
                        "type": "road.error",
                        "message": "Paquete FBook inválido.",
                        "details": exc.errors(),
                    }
                )

    except WebSocketDisconnect:
        pass

    finally:
        await manager.disconnect(websocket)
