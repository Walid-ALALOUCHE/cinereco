from pathlib import Path
from random import Random


def main():
    rng = Random(42)
    dest = Path(__file__).resolve().parents[1] / "data" / "synthetic"
    dest.mkdir(parents=True, exist_ok=True)
    with (dest / "movies.dat").open("w", encoding="ascii") as file:
        for movie in range(1, 61):
            genre = ("Adventure", "Comedy", "Mystery")[movie % 3]
            print(f"{movie}::Demo Film {movie}::{genre}", file=file)
    with (dest / "ratings.dat").open("w", encoding="ascii") as file:
        for user in range(1, 61):
            for offset, movie in enumerate(rng.sample(range(1, 61), 25)):
                rating = rng.randint(4, 5) if user % 3 == movie % 3 else rng.randint(1, 3)
                print(f"{user}::{movie}::{rating}::{1000000 + offset}", file=file)


if __name__ == '__main__':
    main()
