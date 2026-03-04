"""
GeoLife Dataset Downloader.

Downloads the Microsoft GeoLife GPS Trajectories dataset.
The dataset contains 17,621 trajectories from 182 users over 5+ years.

Source: https://www.microsoft.com/en-us/research/publication/geolife-gps-trajectory-dataset-user-guide/
"""

import os
import sys
import zipfile
import requests
from tqdm import tqdm


GEOLIFE_URL = "https://download.microsoft.com/download/F/4/8/F4894AA5-FDBC-481E-9285-D5F8C4C4F039/Geolife%20Trajectories%201.3.zip"
DEFAULT_OUTPUT = "data/raw"


def download_geolife(output_dir: str = DEFAULT_OUTPUT) -> str:
    """Download and extract the GeoLife dataset."""
    os.makedirs(output_dir, exist_ok=True)
    zip_path = os.path.join(output_dir, "geolife.zip")

    extract_dir = os.path.join(output_dir, "Geolife Trajectories 1.3")
    if os.path.exists(extract_dir):
        print(f"GeoLife data already exists at {extract_dir}")
        return extract_dir

    print(f"Downloading GeoLife dataset...")
    print(f"URL: {GEOLIFE_URL}")
    print(f"This may take several minutes (~300 MB)...")

    response = requests.get(GEOLIFE_URL, stream=True)
    response.raise_for_status()
    total_size = int(response.headers.get("content-length", 0))

    with open(zip_path, "wb") as f:
        with tqdm(total=total_size, unit="B", unit_scale=True, desc="Downloading") as pbar:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
                pbar.update(len(chunk))

    print("Extracting...")
    with zipfile.ZipFile(zip_path, "r") as zf:
        zf.extractall(output_dir)

    os.remove(zip_path)
    print(f"GeoLife dataset extracted to {extract_dir}")
    return extract_dir


if __name__ == "__main__":
    output = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_OUTPUT
    download_geolife(output)
