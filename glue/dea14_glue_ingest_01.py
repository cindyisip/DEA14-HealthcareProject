"""
DEA14 Glue job 1: dea14-west1-dev-glue-ingest-01 (Python shell, Python 3.9)
Copies CSV files from a Google Drive folder into S3 raw/<dataset>/<file name>.
Skips a file when its Drive md5 matches the md5 stored on the S3 object.

Job parameters:
  --SECRET_NAME      dea14/dev/gdrive-sa-key
  --DRIVE_FOLDER_ID  your dea14-cms-data folder ID
  --BUCKET           dea14-west1-dev-s3-cms-01
  --additional-python-modules  google-api-python-client,google-auth
Optional, for a test run only:
  --FILE_FILTER      part of one file name, e.g. Ownership  (only matching files are processed)
"""
import sys
import re
import json
import logging
import tempfile

import boto3
from botocore.exceptions import ClientError
from awsglue.utils import getResolvedOptions
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", force=True)
log = logging.getLogger("dea14-ingest")

# 1. Read job parameters
args = getResolvedOptions(sys.argv, ["SECRET_NAME", "DRIVE_FOLDER_ID", "BUCKET"])
FILE_FILTER = None
if "--FILE_FILTER" in sys.argv:
    FILE_FILTER = getResolvedOptions(sys.argv, ["FILE_FILTER"])["FILE_FILTER"]

s3 = boto3.client("s3")

# 2. Get the service account key from Secrets Manager and sign in to Drive
secret = boto3.client("secretsmanager").get_secret_value(SecretId=args["SECRET_NAME"])
creds = service_account.Credentials.from_service_account_info(
    json.loads(secret["SecretString"]),
    scopes=["https://www.googleapis.com/auth/drive.readonly"],
)
drive = build("drive", "v3", credentials=creds, cache_discovery=False)


def list_drive_files(folder_id):
    """3. List every file in the folder with its md5 checksum."""
    files, token = [], None
    while True:
        resp = drive.files().list(
            q=f"'{folder_id}' in parents and trashed = false",
            fields="nextPageToken, files(id, name, md5Checksum, size)",
            pageSize=1000,
            pageToken=token,
            supportsAllDrives=True,
            includeItemsFromAllDrives=True,
        ).execute()
        files.extend(resp.get("files", []))
        token = resp.get("nextPageToken")
        if not token:
            return files


def clean_name(name):
    """4. Strip the 'Copy of ' prefix and build the dataset folder name."""
    name = re.sub(r"^Copy of\s+", "", name).strip()
    stem = re.sub(r"\.csv$", "", name, flags=re.IGNORECASE)
    dataset = re.sub(r"[^a-z0-9]+", "_", stem.lower()).strip("_")
    return name, dataset


def s3_md5(key):
    """5. Return the md5 stored on the S3 object, or None if it doesn't exist."""
    try:
        return s3.head_object(Bucket=args["BUCKET"], Key=key)["Metadata"].get("md5")
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


copied = skipped = 0
for f in list_drive_files(args["DRIVE_FOLDER_ID"]):
    if not f["name"].lower().endswith(".csv"):
        log.info("ignored (not a CSV): %s", f["name"])
        continue
    if FILE_FILTER and FILE_FILTER.lower() not in f["name"].lower():
        continue

    file_name, dataset = clean_name(f["name"])
    key = f"raw/{dataset}/{file_name}"
    md5 = f.get("md5Checksum")

    # 6. Skip unchanged files
    if md5 and s3_md5(key) == md5:
        log.info("skipped (unchanged): %s", key)
        skipped += 1
        continue

    # 7. Download to a temp file in chunks, then upload with the md5 as metadata
    with tempfile.NamedTemporaryFile() as tmp:
        downloader = MediaIoBaseDownload(
            tmp, drive.files().get_media(fileId=f["id"]), chunksize=50 * 1024 * 1024
        )
        done = False
        while not done:
            _, done = downloader.next_chunk()
        tmp.flush()
        s3.upload_file(
            tmp.name, args["BUCKET"], key,
            ExtraArgs={"Metadata": {"md5": md5 or "", "drive-file-id": f["id"]}},
        )
    log.info("copied: %s (%s bytes)", key, f.get("size"))
    copied += 1

# 8. Summary for the run log
log.info("done: %d copied, %d skipped", copied, skipped)
