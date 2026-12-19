import os
import urllib.request
import zipfile
import xml.etree.ElementTree as ET

BASE_URL = "https://divvy-tripdata.s3.amazonaws.com/"
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(PROJECT_DIR, "data", "raw")

# Months to download (format YYYYMM). Start with ONE month to test.
MONTHS = [
    "202601",
    "202603",
    "202605",
    "202607",
    "202609",
    "202611",
]


def list_available_files():
    """Ask the bucket which monthly zip files exist, with their size in MB."""
    with urllib.request.urlopen(BASE_URL) as response:
        root = ET.fromstring(response.read())
    files = {}
    for item in root.iter():
        if item.tag.endswith("Contents"):
            key = size = None
            for child in item:
                if child.tag.endswith("Key"):
                    key = child.text
                elif child.tag.endswith("Size"):
                    size = int(child.text)
            if key and key.endswith("-divvy-tripdata.zip"):
                files[key] = size / (1024 * 1024)
    return files


def main():
    os.makedirs(RAW_DIR, exist_ok=True)
    available = list_available_files()

    print("Last 14 monthly files available:")
    for key in sorted(available)[-14:]:
        print(f"  {key}  ({available[key]:.0f} MB zipped)")

    for month in MONTHS:
        key = f"{month}-divvy-tripdata.zip"
        if key not in available:
            print(f"\n{key} NOT found in the list above, skipping.")
            continue
        zip_path = os.path.join(RAW_DIR, key)
        print(f"\nDownloading {key} ...")
        urllib.request.urlretrieve(BASE_URL + key, zip_path)
        with zipfile.ZipFile(zip_path) as z:
            for name in z.namelist():
                if name.endswith(".csv") and not name.startswith("__MACOSX"):
                    z.extract(name, RAW_DIR)
                    print("  extracted:", name)
        os.remove(zip_path)  # keep only the CSV


if __name__ == "__main__":
    main()