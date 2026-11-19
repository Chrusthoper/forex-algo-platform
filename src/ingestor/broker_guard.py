"""Guardas compartidas para no operar nunca contra produccion."""

from __future__ import annotations

LIVE_PORTS = {4001, 4003, 7496}


def assert_paper(port: int, account_mode: str) -> None:
    if str(account_mode).strip().lower() != "paper":
        raise RuntimeError(
            "IB_ACCOUNT_MODE debe ser 'paper'. Esta plataforma no permite trading real."
        )
    if int(port) in LIVE_PORTS:
        raise RuntimeError(
            f"puerto IB de produccion bloqueado: {port}. Usa TWS paper 7497, "
            "IB Gateway paper 4002 o el contenedor ib-gateway 4004."
        )
