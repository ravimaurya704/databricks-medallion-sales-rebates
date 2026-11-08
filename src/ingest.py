import os
from pathlib import Path
from azure.storage.blob import ContainerClient

ACCOUNT = "sttiliedatachallenge"
CONTAINER = "til-ie-data-challenge"
ROOT = Path(__file__).resolve().parents[1]      # script lives in src/, so parent of src is the repo root
RAW_DIR = ROOT / "src" / "data" / "raw"


def load_token() -> str:
    token = os.getenv("AZURE_SAS_TOKEN")
    if not token and Path(".env").exists():
        for line in Path(".env").read_text().splitlines():
            if line.startswith("AZURE_SAS_TOKEN="):
                token = line.split("=", 1)[1].strip()
    if not token:
        raise SystemExit("AZURE_SAS_TOKEN not set (env var or .env)")
    return token.lstrip("?").strip('"').strip("'")


def main():
    client = ContainerClient(
        account_url=f"https://{ACCOUNT}.blob.core.windows.net",
        container_name=CONTAINER,
        credential=load_token(),
    )
    for prefix in ("sales/", "rebates/"):
        blobs = [b for b in client.list_blobs(name_starts_with=prefix)
                 if not b.name.endswith("/")]
        print(f"{prefix}: {len(blobs)} file(s)")
        for b in blobs:
            target = RAW_DIR / b.name
            if target.exists() and target.stat().st_size == b.size:
                print(f"  skipped {b.name} (already downloaded)")
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            with open(target, "wb") as f:
                client.download_blob(b.name).readinto(f)
            print(f"  downloaded {b.name} ({b.size:,} bytes) -> {target}")


if __name__ == "__main__":
    main()