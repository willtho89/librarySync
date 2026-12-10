from librarysync.jobs import letterboxd_import


def film_payload(production_id: str = "a1") -> dict:
    return {
        "id": production_id,
        "name": f"Film {production_id}",
        "releaseYear": 2020,
        "rating": 3.85,
        "links": [
            {
                "type": "letterboxd",
                "id": production_id,
                "url": f"https://letterboxd.com/film/film-{production_id}/",
            },
            {"type": "imdb", "id": "tt7618604", "url": "https://www.imdb.com/title/tt7618604/"},
            {"type": "tmdb", "id": "553585", "url": "https://www.themoviedb.org/movie/553585"},
        ],
    }


def test_extract_ids_and_raw_read_list_form_links():
    payload = film_payload()
    assert letterboxd_import._extract_imdb_id(payload) == "tt7618604"
    assert letterboxd_import._extract_tmdb_id(payload) == "553585"
    sanitized = letterboxd_import._sanitize_film_payload(payload)
    assert [entry["type"] for entry in sanitized["links"]] == ["letterboxd", "imdb", "tmdb"]
    assert sanitized["links"][2]["id"] == "553585"
