import streamlit as st
from streamlit_serverside_pivot import st_serverside_pivot
from trades import start

st.set_page_config(page_title="Live trades", layout="wide")
adapter, status = st.cache_resource(start)()  # one feed for all visitors
st.title("Live trades from Binance")


@st.fragment(run_every=5)
def connection():
    st.caption(status["text"])


connection()
st_serverside_pivot(
    adapter=adapter,
    table="trades",
    key="trades",
    row_fields=["symbol", "side"],
    val_configs=[
        {"field": "id", "agg": "count", "label": "Trades", "format": "fixed:0"},
        {"field": "amount", "agg": "sum", "label": "Amount (USDT)", "format": "fixed:0"},
        {"field": "amount", "agg": "max", "label": "Largest trade", "format": "fixed:0"},
    ],
    availableFieldList=["symbol", "side", "minute", "price", "quantity", "amount"],
    streamingConfig={"enabled": True},
    defaultTheme="dark" if st.context.theme.type == "dark" else "flash",
)
