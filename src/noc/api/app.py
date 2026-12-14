"""FastAPI application serving pipeline outputs and static web assets."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

from ..config import Config, load_config
from ..ingest import load_cells
from ..models import Cell


def _read_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _cell_to_dict(cell: Cell) -> dict[str, Any]:
    return {
        "cell_id": cell.cell_id,
        "site_id": cell.site_id,
        "cluster": cell.cluster,
        "vendor": cell.vendor,
        "band_mhz": cell.band_mhz,
        "status": cell.status,
        "decommissioned_at": (
            cell.decommissioned_at.isoformat().replace("+00:00", "Z")
            if cell.decommissioned_at is not None
            else None
        ),
    }


def _inject_handover_ref(body_bytes: bytes, handover_ref: str) -> bytes:
    payload = json.loads(body_bytes.decode("utf-8"))
    if isinstance(payload, dict):
        payload["handover_ref"] = handover_ref
    else:
        payload = {"data": payload, "handover_ref": handover_ref}
    return json.dumps(payload).encode("utf-8")


def create_app(
    output_dir: str | Path = "data/output",
    cells_path: str | Path = "data/raw/cells.csv",
    web_dir: str | Path = "web",
    config_path: str | Path | None = "config.yaml",
) -> FastAPI:
    """Create and configure the FastAPI application."""
    out_path = Path(output_dir)
    cells_file = Path(cells_path)
    web_path = Path(web_dir)

    config = (
        load_config(config_path)
        if config_path is not None and Path(config_path).is_file()
        else Config()
    )
    handover_ref = config.handover_ref
    bytes_per_gb = float(config.bytes_per_gb) if config.bytes_per_gb else 1e9

    app = FastAPI(title="Digiplus Night Shift Handover NOC API")

    @app.middleware("http")
    async def handover_ref_middleware(request: Request, call_next: Any) -> Response:
        """Inject top-level handover_ref into every JSON response, including errors."""
        try:
            response = await call_next(request)
        except Exception:
            response = JSONResponse(
                status_code=500,
                content={"detail": "Internal server error"},
            )

        content_type = response.headers.get("content-type", "").lower()
        if "application/json" not in content_type:
            return response

        chunks = [chunk async for chunk in response.body_iterator]
        raw_body = b"".join(chunks)
        updated_body = _inject_handover_ref(raw_body, handover_ref)
        headers = dict(response.headers)
        headers["content-length"] = str(len(updated_body))
        return Response(
            content=updated_body,
            status_code=response.status_code,
            headers=headers,
            media_type="application/json",
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.detail},
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={"detail": exc.errors()},
        )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse(
            status_code=500,
            content={"detail": "Internal server error", "handover_ref": handover_ref},
        )

    def _load_cells_map() -> dict[str, Cell]:
        if not cells_file.is_file():
            return {}
        return load_cells(cells_file)

    @app.get("/api/summary")
    def get_summary() -> dict[str, Any]:
        clean = _read_json(out_path / "clean_summary.json", {})
        prb = _read_json(out_path / "prb_summary.json", {})
        traffic = _read_json(out_path / "traffic_per_cell.json", {})
        incidents = _read_json(out_path / "incidents.json", [])
        sleeping = _read_json(out_path / "sleeping_cells.json", [])
        evaluation = _read_json(out_path / "evaluation.json", {})
        total_bytes = sum(int(v) for v in traffic.values())
        return {
            "clean_summary": clean,
            "prb_summary": prb,
            "total_traffic_bytes": total_bytes,
            "total_traffic_gb": round(total_bytes / bytes_per_gb, 2),
            "incidents_count": len(incidents),
            "sleeping_cells_count": len(sleeping),
            "evaluation": evaluation,
        }

    @app.get("/api/incidents")
    def list_incidents(
        classification: Literal["PLANNED", "UNPLANNED"] | None = None,
        site_id: str | None = None,
        limit: int = Query(default=500, ge=1, le=5000),
    ) -> dict[str, Any]:
        incidents = _read_json(out_path / "incidents.json", [])
        filtered = [
            inc
            for inc in incidents
            if (classification is None or inc.get("classification") == classification)
            and (site_id is None or inc.get("site_id") == site_id)
        ]
        return {"incidents": filtered[:limit], "count": len(filtered)}

    @app.get("/api/incidents/{id}")
    def get_incident(id: str) -> dict[str, Any]:
        incidents = _read_json(out_path / "incidents.json", [])
        for inc in incidents:
            if inc.get("incident_id") == id:
                return dict(inc)
        raise HTTPException(status_code=404, detail=f"Incident {id!r} not found")

    @app.get("/api/traffic")
    def get_traffic(
        limit: int = Query(default=500, ge=1, le=5000),
    ) -> dict[str, Any]:
        traffic = _read_json(out_path / "traffic_per_cell.json", {})
        total_bytes = sum(int(v) for v in traffic.values())
        items = dict(list(sorted(traffic.items()))[:limit])
        return {
            "traffic_per_cell": items,
            "total_bytes": total_bytes,
            "total_gb": round(total_bytes / bytes_per_gb, 2),
            "count": len(traffic),
        }

    @app.get("/api/cells")
    def list_cells(
        vendor: str | None = None,
        status: str | None = None,
        site_id: str | None = None,
        limit: int = Query(default=500, ge=1, le=5000),
    ) -> dict[str, Any]:
        cells_map = _load_cells_map()
        traffic = _read_json(out_path / "traffic_per_cell.json", {})
        sleeping_ids = {
            item["cell_id"]
            for item in _read_json(out_path / "sleeping_cells.json", [])
            if "cell_id" in item
        }
        items: list[dict[str, Any]] = []
        for cid in sorted(cells_map):
            cell = cells_map[cid]
            if vendor is not None and cell.vendor.upper() != vendor.upper():
                continue
            if status is not None and cell.status.lower() != status.lower():
                continue
            if site_id is not None and cell.site_id != site_id:
                continue
            entry = _cell_to_dict(cell)
            entry["traffic_bytes"] = traffic.get(cid, 0)
            entry["is_sleeping"] = cid in sleeping_ids
            items.append(entry)
        return {"cells": items[:limit], "count": len(items)}

    @app.get("/api/cells/{cell_id}")
    def get_cell(cell_id: str) -> dict[str, Any]:
        cells_map = _load_cells_map()
        traffic = _read_json(out_path / "traffic_per_cell.json", {})
        matrix = _read_json(out_path / "status_matrix.json", {})
        incidents = _read_json(out_path / "incidents.json", [])
        sleeping = _read_json(out_path / "sleeping_cells.json", [])

        cell = cells_map.get(cell_id)
        if cell is None and cell_id not in traffic and cell_id not in matrix:
            raise HTTPException(status_code=404, detail=f"Cell {cell_id!r} not found")

        payload = (
            _cell_to_dict(cell)
            if cell is not None
            else {"cell_id": cell_id, "site_id": ""}
        )
        payload["traffic_bytes"] = traffic.get(cell_id, 0)
        payload["timeline"] = matrix.get(cell_id, "")
        payload["incidents"] = [
            inc for inc in incidents if cell_id in inc.get("cell_ids", [])
        ]
        sleeping_match = next(
            (item for item in sleeping if item.get("cell_id") == cell_id), None
        )
        payload["sleeping"] = sleeping_match
        return payload

    @app.get("/api/timeline")
    def get_timeline(
        cell_id: str | None = None,
        limit: int = Query(default=500, ge=1, le=5000),
    ) -> dict[str, Any]:
        matrix = _read_json(out_path / "status_matrix.json", {})
        if cell_id is not None:
            if cell_id not in matrix:
                raise HTTPException(status_code=404, detail=f"Cell {cell_id!r} not in timeline")
            return {"timeline": {cell_id: matrix[cell_id]}, "count": 1}
        subset = dict(list(sorted(matrix.items()))[:limit])
        return {"timeline": subset, "count": len(matrix)}

    @app.get("/api/sleeping-cells")
    def get_sleeping_cells() -> dict[str, Any]:
        sleeping = _read_json(out_path / "sleeping_cells.json", [])
        return {"sleeping_cells": sleeping, "count": len(sleeping)}

    @app.get("/api/evaluation")
    def get_evaluation() -> dict[str, Any]:
        evaluation = _read_json(out_path / "evaluation.json", {})
        baseline = _read_json(out_path / "evaluation_baseline.json", None)
        result = dict(evaluation)
        if baseline is not None:
            result["baseline"] = baseline
        return result

    @app.get("/api/benchmark")
    def get_benchmark() -> dict[str, Any]:
        records = _read_json(out_path / "benchmark.json", [])
        return {"benchmark": records, "count": len(records)}

    @app.api_route("/api/{rest:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH"], include_in_schema=False)
    def api_not_found(rest: str) -> None:
        raise HTTPException(status_code=404, detail=f"API endpoint '/api/{rest}' not found")

    if web_path.is_dir():
        app.mount("/", StaticFiles(directory=str(web_path), html=True), name="web")

    return app


app = create_app()
