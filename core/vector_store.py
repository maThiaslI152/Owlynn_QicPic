"""Chroma vector store helpers for face embeddings."""

from __future__ import annotations

from pathlib import Path
from typing import Iterable, Optional


def _get_chroma_client(store_dir: Path):
    try:
        import chromadb
    except Exception:
        return None
    store_dir.mkdir(parents=True, exist_ok=True)
    return chromadb.PersistentClient(path=str(store_dir))


def upsert_face_embeddings(
    store_dir: Path,
    records: Iterable[dict],
    collection_name: str = "face_embeddings",
) -> bool:
    """
    Upsert embeddings into ChromaDB.

    Returns False when Chroma is unavailable so callers can continue gracefully.
    """
    client = _get_chroma_client(store_dir)
    if client is None:
        return False

    collection = client.get_or_create_collection(name=collection_name)
    ids = []
    embeddings = []
    metadatas = []
    documents = []
    for rec in records:
        ids.append(str(rec["embedding_id"]))
        embeddings.append(rec["embedding"])
        metadatas.append(
            {
                "asset_id": int(rec["asset_id"]),
                "session_id": int(rec["session_id"]),
                "cluster_id": int(rec["cluster_id"]) if rec.get("cluster_id") is not None else -1,
            }
        )
        documents.append(rec.get("document", "face_embedding"))

    if ids:
        collection.upsert(ids=ids, embeddings=embeddings, metadatas=metadatas, documents=documents)
    return True


def delete_session_embeddings(
    store_dir: Path, session_id: int, collection_name: str = "face_embeddings"
) -> bool:
    client = _get_chroma_client(store_dir)
    if client is None:
        return False
    collection = client.get_or_create_collection(name=collection_name)
    collection.delete(where={"session_id": int(session_id)})
    return True

