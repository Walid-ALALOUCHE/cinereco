"""Download MovieLens 1M for local research use."""
from pathlib import Path
from urllib.request import urlretrieve
from zipfile import ZipFile

URL = "https://files.grouplens.org/datasets/movielens/ml-1m.zip"
ROOT = Path(__file__).resolve().parents[1]
FILES = ("ratings.dat", "movies.dat", "README")


def main():
    data = ROOT / "data"
    data.mkdir(exist_ok=True)
    archive = data / "ml-1m.zip"
    if not archive.exists():
        temporary_archive = archive.with_suffix('.zip.part')
        urlretrieve(URL, temporary_archive)
        temporary_archive.replace(archive)
    destination = data / "ml-1m"
    destination.mkdir(exist_ok=True)
    with ZipFile(archive) as source:
        for filename in FILES:
            (destination / filename).write_bytes(source.read(f"ml-1m/{filename}"))
    print(f"Dataset ready at {destination}")


if __name__ == "__main__":
    main()
