import io
import os

from azure.storage.blob import BlobServiceClient

try:
    from pycolines.core.utils.catalogs import get_current_conf
    from pycolines.core.databricks.notebook import get_dbutils
except ModuleNotFoundError:
    from src.utils.databricks import get_current_conf
    from pycolines.databricks.utils import get_dbutils


def get_blob_service_client(storage_account: str, key: str) -> BlobServiceClient:
    dbutils = get_dbutils()
    return BlobServiceClient(
        account_url=f"https://{storage_account}.blob.core.windows.net",
        credential=dbutils.secrets.get("akv0dat0prd", key),
    )


def upload_file_to_dls(df, path, storage_account, container, doc_storage_key = None):
    """
    Upload a file to azure blob storage and return a URL which contains
    the path to which said file was written
    """
    # this key is provided by the devops team, and it's simply a key
    # needed to write to the storage
    if not doc_storage_key:
        doc_storage_key = os.environ["BLOB_STORAGE_KEY_DOC"]

    blob_service_client = BlobServiceClient(
        account_url=f"https://{storage_account}.blob.core.windows.net",
        credential=doc_storage_key,
    )

    container_client = blob_service_client.get_container_client(container)
    blob_client = container_client.get_blob_client(path)

    # we need to write the file to a csv in azure blob storage, but we also
    # want to capture the final placeholder to write it to. This is the
    # least problematic way to do so, since that way we have full control over
    # how the file gets called and where it is
    df_bytes = df.toPandas()
    file_bytes = io.BytesIO()
    df_bytes.to_csv(file_bytes, index=False, encoding="utf-8")

    # possition pointer at the start of the csv
    file_bytes.seek(0)
    byte_array = file_bytes.getvalue()

    blob_client.upload_blob(byte_array, overwrite=True)

    blob_url = blob_client.url
    return blob_url




def delete_files_in_folder(storage_account, container, folder_path, doc_storage_key=None):
    """
    Deletes all files in the specified folder (prefix) in Azure Blob Storage and restores the folder
    as an empty folder after deletion by uploading a dummy blob (empty file).
    """
    if not doc_storage_key:
        doc_storage_key = os.environ.get("BLOB_STORAGE_KEY_DOC")

    # Ensure doc_storage_key is set
    if not doc_storage_key:
        raise ValueError("Storage key is required")

    try:
        # Initialize Blob service client
        blob_service_client = BlobServiceClient(
            account_url=f"https://{storage_account}.blob.core.windows.net",
            credential=doc_storage_key,
        )
        
        # Get the container client
        container_client = blob_service_client.get_container_client(container)

        # List blobs in the specified folder (prefix) using 'name_starts_with' to match the folder path
        blob_list = container_client.list_blobs(name_starts_with=folder_path)
        
        # Loop through the blobs and delete each one
        for blob in blob_list:
            # Ensure we delete only files (skip folder-like blobs ending with '/')
            if not blob.name.endswith('/'):
                blob_client = container_client.get_blob_client(blob.name)
                blob_client.delete_blob()
                print(f"Deleted blob: {blob.name}")
            else:
                print(f"Skipped folder blob: {blob.name}")  # Folders are blobs with a trailing '/'

        # After deleting all the blobs, recreate the folder as an empty folder (upload a dummy blob)
        dummy_blob_name = folder_path.rstrip('/') + '/'  # Ensure it ends with '/'
        container_client.upload_blob(name=dummy_blob_name, data=b'', overwrite=True)
        print(f"Restored the folder: {dummy_blob_name}")

    except Exception as e:
        raise RuntimeError(f"An error occurred while deleting the files and restoring the folder: {e}")


def resolve_full_table_path(
    full_table_name: str,
    storage_account_name: str = None,
    container_name: str = None,
) -> str:
    conf = get_current_conf()
    storage_account_name = storage_account_name or conf.dls.storage_account
    container_name = container_name or conf.dls.containers.dls_data
    return (
        "abfss://"
        f"{container_name}@{storage_account_name}"
        ".dfs.core.windows.net/"
        f"{'/'.join(full_table_name.split('.'))}"
    )


def resolve_agnostic_table_name(
    full_table_name: str,
) -> str:
    db, schema, tbl = full_table_name.split(".")
    agnostic_db = str(db)
    if agnostic_db.split("_")[-1] in ("dev", "qa", "prd"):
        agnostic_db = "_".join(agnostic_db.split("_")[:-1])
    return ".".join(
        [
            agnostic_db,
            schema,
            tbl,
        ]
    )


def upload_generic_to_blob(
    blob_service_client: BlobServiceClient,
    container_name: str,
    blob_name: str,
    data: io.BytesIO,
):
    blob_client = blob_service_client.get_blob_client(
        container=container_name, blob=blob_name
    )
    blob_client.upload_blob(data=data, overwrite=True)


def last_modified_file(path: str) -> str:
    dbutils = get_dbutils()
    rule_file_list = dbutils.fs.ls(path)
    sorted_file_list = sorted(
        rule_file_list, key=lambda file: file.modificationTime, reverse=True
    )
    return sorted_file_list[0].path
