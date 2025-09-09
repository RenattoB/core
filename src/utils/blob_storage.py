import logging
from typing import Any, Dict, Tuple, Optional
from azure.storage.blob import BlobServiceClient

def upload_get_uri(BLOB_ACCOUNT_NAME,BLOB_ACCOUNK_KEY,BLOB_CONTAINER, path, file): 
    blob_service_client = BlobServiceClient(account_url=f"https://{BLOB_ACCOUNT_NAME}.blob.core.windows.net", credential=BLOB_ACCOUNK_KEY)
    container_client = blob_service_client.get_container_client(BLOB_CONTAINER)
 
    blob_client = container_client.get_blob_client(path)
    blob_client.upload_blob(file, overwrite=True)

    blob_url = blob_client.url
    return blob_url
