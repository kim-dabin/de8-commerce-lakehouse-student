# Copy the entry INSIDE this dictionary into MODELS in scripts/pipeline.py.
# A tuple key: refresh() partitions, filters NULLs and joins on both columns.
MODELS_ADDITIONS = {
    "seller_stock": (("seller_id", "product_id"), {"seller_id": "STRING", "product_id": "STRING", "stock": "BIGINT", "status": "STRING"}),
}
