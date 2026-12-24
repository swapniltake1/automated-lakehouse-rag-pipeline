import streamlit as st
from rag_engine import retrieve_chunks, generate_cited_answer, collection

st.set_page_config(page_title="BFSI Lakehouse RAG Assistant", page_icon="📊")
st.title("BFSI Lakehouse RAG Assistant")
st.caption(f"ADLS Gen2 • ADF • Databricks Delta • ChromaDB ({collection.count()} chunks loaded)")

query = st.text_input("Ask a question about the latest ingested BFSI news:")

if st.button("Ask") and query:
    with st.spinner("Searching Gold vector store and generating cited answer..."):
        chunks = retrieve_chunks(query, top_k=3)
        if not chunks:
            st.warning("No matching chunks found in ChromaDB.")
        else:
            answer = generate_cited_answer(query, chunks)
            st.markdown("### Answer")
            st.write(answer)

            st.markdown("### Sources & Citations")
            for idx, ch in enumerate(chunks, start=1):
                meta = ch["metadata"]
                title = meta.get("title", "Untitled")
                url = meta.get("url", "#")
                source = meta.get("source_name", "Unknown")
                with st.expander(f"[{idx}] {title} ({source})"):
                    st.write(ch["text"])
                    st.markdown(f"[Read original article]({url}) • Published: `{meta.get('published_at', '')}`")