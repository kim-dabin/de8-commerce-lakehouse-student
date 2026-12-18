# Copy the entries INSIDE this dictionary into MODELS in scripts/pipeline.py.
# Keep the existing entries; this standalone file does not update the pipeline.
# A composite key is a tuple of columns, e.g. "seller_stock": (("seller_id", "product_id"), {...}).
MODELS_ADDITIONS = {
    "products": ("product_id", {"product_id": "STRING", "product_name": "STRING"}),
    "price_offers": ("offer_id", {"offer_id": "STRING", "product_id": "STRING", "seller_id": "STRING", "price": "BIGINT", "status": "STRING"}),
}
