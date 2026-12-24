import os
import zipfile
import chromadb
from sentence_transformers import SentenceTransformer
from google import genai
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv

load_dotenv()

CHROMA_PATH = os.getenv("CHROMA_PATH", "/home/site/wwwroot/chroma_bfsi_rag")
COLLECTION_NAME = "bfsi_news_rag"

def download_chroma_from_adls():
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        return  # skips download if testing locally without Azure connection string

    blob_service = BlobServiceClient.from_connection_string(conn_str)
    blob_client = blob_service.get_blob_client(
        container="gold",
        blob="chroma_bfsi_rag_backup.zip"
    )
    os.makedirs(CHROMA_PATH, exist_ok=True)
    zip_path = os.path.join(os.path.dirname(CHROMA_PATH), "chroma_bfsi_rag_backup.zip")

    with open(zip_path, "wb") as f:
        f.write(blob_client.download_blob().readall())

    with zipfile.ZipFile(zip_path, "r") as z:
        z.extractall(CHROMA_PATH)

# Pull latest ChromaDB snapshot from ADLS Gen2 when the app starts
download_chroma_from_adls()

embed_model = SentenceTransformer("all-MiniLM-L6-v2")
chroma_client = chromadb.PersistentClient(path=CHROMA_PATH)
collection = chroma_client.get_or_create_collection(name=COLLECTION_NAME)
llm_client = genai.Client(api_key=os.getenv("GEMINI_API_KEY"))

def retrieve_chunks(query: str, top_k: int = 3):
    query_vec = embed_model.encode([query]).tolist()
    results = collection.query(
        query_embeddings=query_vec,
        n_results=top_k,
        include=["documents", "metadatas", "distances"]
    )
    chunks = []
    if results["documents"] and results["documents"][0]:
        for doc, meta, dist in zip(
            results["documents"][0],
            results["metadatas"][0],
            results["distances"][0]
        ):
            chunks.append({"text": doc, "metadata": meta, "distance": dist})
    return chunks

def generate_cited_answer(query: str, chunks: list):
    context_blocks = []
    for idx, ch in enumerate(chunks, start=1):
        meta = ch["metadata"]
        context_blocks.append(
            f"[{idx}] Title: {meta.get('title')}\n"
            f"Source: {meta.get('source_name')} | Date: {meta.get('published_at')}\n"
            f"URL: {meta.get('url')}\n"
            f"Content: {ch['text']}"
        )
    context_text = "\n\n".join(context_blocks)

    prompt = (
        "You are a BFSI Research Assistant. Answer the user's question using ONLY the context below. "
        "Cite sources inline using [1], [2], etc. If the context does not contain the answer, say so clearly.\n\n"
        f"Context:\n{context_text}\n\n"
        f"Question: {query}\nAnswer:"
    )

    response = llm_client.models.generate_content(
        model="gemini-2.5-flash",
        contents=prompt
    )
    return response.text