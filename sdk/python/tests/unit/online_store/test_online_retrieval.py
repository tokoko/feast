import os
import sqlite3
import time

import numpy as np
import pandas as pd
import pytest
import sqlite_vec
from pandas.testing import assert_frame_equal

from feast import FeatureStore, RepoConfig
from feast.errors import FeatureViewNotFoundException
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import FloatList as FloatListProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RegistryConfig
from feast.torch_wrapper import get_torch
from feast.utils import _utc_now
from tests.universal.feature_repos.universal.feature_views import TAGS
from tests.utils.cli_repo_creator import CliRunner, get_example_repo

needs_sqlite_extensions = pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "enable_load_extension"),
    reason="This Python was built without support for SQLite extensions",
)


def test_get_online_features() -> None:
    """
    Test reading from the online store in local mode.
    """
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"),
        "file",
    ) as store:
        # Write some data to two tables
        driver_locations_fv = store.get_feature_view(name="driver_locations")
        customer_profile_fv = store.get_feature_view(name="customer_profile")
        customer_driver_combined_fv = store.get_feature_view(
            name="customer_driver_combined"
        )

        provider = store._get_provider()

        driver_key = EntityKeyProto(
            join_keys=["driver_id"], entity_values=[ValueProto(int64_val=1)]
        )
        provider.online_write_batch(
            config=store.config,
            table=driver_locations_fv,
            data=[
                (
                    driver_key,
                    {
                        "lat": ValueProto(double_val=0.1),
                        "lon": ValueProto(string_val="1.0"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        customer_key = EntityKeyProto(
            join_keys=["customer_id"], entity_values=[ValueProto(string_val="5")]
        )
        provider.online_write_batch(
            config=store.config,
            table=customer_profile_fv,
            data=[
                (
                    customer_key,
                    {
                        "avg_orders_day": ValueProto(float_val=1.0),
                        "name": ValueProto(string_val="John"),
                        "age": ValueProto(int64_val=3),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        customer_key = EntityKeyProto(
            join_keys=["customer_id", "driver_id"],
            entity_values=[ValueProto(string_val="5"), ValueProto(int64_val=1)],
        )
        provider.online_write_batch(
            config=store.config,
            table=customer_driver_combined_fv,
            data=[
                (
                    customer_key,
                    {"trips": ValueProto(int64_val=7)},
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        assert len(store.list_entities()) == 3
        assert len(store.list_entities(tags=TAGS)) == 2

        # Retrieve two features using two keys, one valid one non-existing
        result = store.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[
                {"driver_id": 1, "customer_id": "5"},
                {"driver_id": 1, "customer_id": 5},
            ],
            full_feature_names=False,
        ).to_dict()

        assert "lon" in result
        assert "avg_orders_day" in result
        assert "name" in result
        assert result["driver_id"] == [1, 1]
        assert result["customer_id"] == ["5", "5"]
        assert result["lon"] == ["1.0", "1.0"]
        assert result["avg_orders_day"] == [1.0, 1.0]
        assert result["name"] == ["John", "John"]
        assert result["trips"] == [7, 7]

        tensor_result = store.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[
                {"driver_id": 1, "customer_id": "5"},
                {"driver_id": 1, "customer_id": 5},
            ],
            full_feature_names=False,
        ).to_tensor()

        assert "lon" in tensor_result
        assert "avg_orders_day" in tensor_result
        assert "name" in tensor_result
        assert "trips" in tensor_result
        # Entity values
        torch = get_torch()
        device = "cuda" if torch.cuda.is_available() else "cpu"
        assert torch.equal(
            tensor_result["driver_id"], torch.tensor([1, 1], device=device)
        )
        assert tensor_result["customer_id"] == ["5", "5"]

        # Feature values
        assert tensor_result["lon"] == ["1.0", "1.0"]  # String -> not tensor
        assert torch.equal(
            tensor_result["avg_orders_day"], torch.tensor([1.0, 1.0], device=device)
        )
        assert tensor_result["name"] == ["John", "John"]
        assert torch.equal(tensor_result["trips"], torch.tensor([7, 7], device=device))

        # Ensure features are still in result when keys not found
        result = store.get_online_features(
            features=["customer_driver_combined:trips"],
            entity_rows=[{"driver_id": 0, "customer_id": 0}],
            full_feature_names=False,
        ).to_dict()

        assert "trips" in result

        result = store.get_online_features(
            features=["customer_driver_combined:trips"],
            entity_rows=[{"driver_id": 0, "customer_id": 0}],
            full_feature_names=False,
        ).to_tensor()

        assert "trips" in result
        assert isinstance(result["trips"], torch.Tensor)

        with pytest.raises(KeyError) as excinfo:
            _ = store.get_online_features(
                features=["driver_locations:lon"],
                entity_rows=[{"customer_id": 0}],
                full_feature_names=False,
            ).to_dict()

        error_message = str(excinfo.value)
        assert "Missing join key values for keys:" in error_message
        assert (
            "Missing join key values for keys: ['customer_id', 'driver_id', 'item_id']."
            in error_message
        )
        assert "Provided join_key_values: ['customer_id']" in error_message

        result = store.get_online_features(
            features=["customer_profile_pandas_odfv:on_demand_age"],
            entity_rows=[{"driver_id": 1, "customer_id": "5"}],
            full_feature_names=False,
        ).to_dict()

        assert "on_demand_age" in result
        assert result["driver_id"] == [1]
        assert result["customer_id"] == ["5"]
        assert result["on_demand_age"] == [4]

        # invalid table reference
        with pytest.raises(FeatureViewNotFoundException):
            store.get_online_features(
                features=["driver_locations_bad:lon"],
                entity_rows=[{"driver_id": 1}],
                full_feature_names=False,
            )

        # Create new FeatureStore object with fast cache invalidation
        cache_ttl = 1
        fs_fast_ttl = FeatureStore(
            config=RepoConfig(
                registry=RegistryConfig(
                    path=store.config.registry.path, cache_ttl_seconds=cache_ttl
                ),
                online_store=store.config.online_store,
                project=store.project,
                provider=store.config.provider,
                entity_key_serialization_version=3,
            )
        )

        # Should download the registry and cache it permanently (or until manually refreshed)
        result = fs_fast_ttl.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[{"driver_id": 1, "customer_id": 5}],
            full_feature_names=False,
        ).to_dict()
        assert result["lon"] == ["1.0"]
        assert result["trips"] == [7]

        # Rename the registry.db so that it cant be used for refreshes
        os.rename(store.config.registry.path, store.config.registry.path + "_fake")

        # Wait for registry to expire
        time.sleep(cache_ttl)

        # Will try to reload registry because it has expired (it will fail because we deleted the actual registry file)
        with pytest.raises(FileNotFoundError):
            fs_fast_ttl.get_online_features(
                features=[
                    "driver_locations:lon",
                    "customer_profile:avg_orders_day",
                    "customer_profile:name",
                    "customer_driver_combined:trips",
                ],
                entity_rows=[{"driver_id": 1, "customer_id": 5}],
                full_feature_names=False,
            ).to_dict()

        # Restore registry.db so that we can see if it actually reloads registry
        os.rename(store.config.registry.path + "_fake", store.config.registry.path)

        # Test if registry is actually reloaded and whether results return
        result = fs_fast_ttl.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[{"driver_id": 1, "customer_id": 5}],
            full_feature_names=False,
        ).to_dict()
        assert result["lon"] == ["1.0"]
        assert result["trips"] == [7]

        # Create a registry with infinite cache (for users that want to manually refresh the registry)
        fs_infinite_ttl = FeatureStore(
            config=RepoConfig(
                registry=RegistryConfig(
                    path=store.config.registry.path, cache_ttl_seconds=0
                ),
                online_store=store.config.online_store,
                project=store.project,
                provider=store.config.provider,
                entity_key_serialization_version=3,
            )
        )

        # Should return results (and fill the registry cache)
        result = fs_infinite_ttl.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[{"driver_id": 1, "customer_id": 5}],
            full_feature_names=False,
        ).to_dict()
        assert result["lon"] == ["1.0"]
        assert result["trips"] == [7]

        # Wait a bit so that an arbitrary TTL would take effect
        time.sleep(2)

        # Rename the registry.db so that it cant be used for refreshes
        os.rename(store.config.registry.path, store.config.registry.path + "_fake")

        # TTL is infinite so this method should use registry cache
        result = fs_infinite_ttl.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[{"driver_id": 1, "customer_id": 5}],
            full_feature_names=False,
        ).to_dict()
        assert result["lon"] == ["1.0"]
        assert result["trips"] == [7]

        # Force registry reload (should fail because file is missing)
        with pytest.raises(FileNotFoundError):
            fs_infinite_ttl.refresh_registry()

        # Restore registry.db so that teardown works
        os.rename(store.config.registry.path + "_fake", store.config.registry.path)


def test_online_to_df():
    """
    Test dataframe conversion. Make sure the response columns and rows are
    the same order as the request.
    """
    driver_ids = [1, 2, 3]
    customer_ids = [4, 5, 6]
    name = "foo"
    lon_multiply = 1.0
    lat_multiply = 0.1
    age_multiply = 10
    avg_order_day_multiply = 1.0

    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        # Write three tables to online store
        driver_locations_fv = store.get_feature_view(name="driver_locations")
        customer_profile_fv = store.get_feature_view(name="customer_profile")
        customer_driver_combined_fv = store.get_feature_view(
            name="customer_driver_combined"
        )
        provider = store._get_provider()

        for d, c in zip(driver_ids, customer_ids):
            """
            driver table:
                                    lon                    lat
                1                   1.0                    0.1
                2                   2.0                    0.2
                3                   3.0                    0.3
            """
            driver_key = EntityKeyProto(
                join_keys=["driver_id"], entity_values=[ValueProto(int64_val=d)]
            )
            provider.online_write_batch(
                config=store.config,
                table=driver_locations_fv,
                data=[
                    (
                        driver_key,
                        {
                            "lat": ValueProto(double_val=d * lat_multiply),
                            "lon": ValueProto(string_val=str(d * lon_multiply)),
                        },
                        _utc_now(),
                        _utc_now(),
                    )
                ],
                progress=None,
            )

            """
            customer table
            customer     avg_orders_day          name        age
                4           4.0                  foo4         40
                5           5.0                  foo5         50
                6           6.0                  foo6         60
            """
            customer_key = EntityKeyProto(
                join_keys=["customer_id"], entity_values=[ValueProto(string_val=str(c))]
            )
            provider.online_write_batch(
                config=store.config,
                table=customer_profile_fv,
                data=[
                    (
                        customer_key,
                        {
                            "avg_orders_day": ValueProto(
                                float_val=c * avg_order_day_multiply
                            ),
                            "name": ValueProto(string_val=name + str(c)),
                            "age": ValueProto(int64_val=c * age_multiply),
                        },
                        _utc_now(),
                        _utc_now(),
                    )
                ],
                progress=None,
            )
            """
            customer_driver_combined table
            customer  driver    trips
                4       1       4
                5       2       10
                6       3       18
            """
            combo_keys = EntityKeyProto(
                join_keys=["customer_id", "driver_id"],
                entity_values=[ValueProto(string_val=str(c)), ValueProto(int64_val=d)],
            )
            provider.online_write_batch(
                config=store.config,
                table=customer_driver_combined_fv,
                data=[
                    (
                        combo_keys,
                        {"trips": ValueProto(int64_val=c * d)},
                        _utc_now(),
                        _utc_now(),
                    )
                ],
                progress=None,
            )

        # Get online features in dataframe
        result_df = store.get_online_features(
            features=[
                "driver_locations:lon",
                "driver_locations:lat",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_profile:age",
                "customer_driver_combined:trips",
            ],
            # Reverse the row order
            entity_rows=[
                {"driver_id": d, "customer_id": c}
                for (d, c) in zip(reversed(driver_ids), reversed(customer_ids))
            ],
        ).to_df()
        """
        Construct the expected dataframe with reversed row order like so:
        driver  customer     lon    lat     avg_orders_day      name        age     trips
            3       6        3.0    0.3         6.0             foo6        60       18
            2       5        2.0    0.2         5.0             foo5        50       10
            1       4        1.0    0.1         4.0             foo4        40       4
        """
        df_dict = {
            "driver_id": driver_ids,
            "customer_id": [str(c) for c in customer_ids],
            "lon": [str(d * lon_multiply) for d in driver_ids],
            "lat": [d * lat_multiply for d in driver_ids],
            "avg_orders_day": [c * avg_order_day_multiply for c in customer_ids],
            "name": [name + str(c) for c in customer_ids],
            "age": [c * age_multiply for c in customer_ids],
            "trips": [d * c for (d, c) in zip(driver_ids, customer_ids)],
        }
        # Requested column order
        ordered_column = [
            "driver_id",
            "customer_id",
            "lon",
            "lat",
            "avg_orders_day",
            "name",
            "age",
            "trips",
        ]
        expected_df = pd.DataFrame({k: reversed(v) for (k, v) in df_dict.items()})
        assert_frame_equal(result_df[ordered_column], expected_df)


@needs_sqlite_extensions
def test_sqlite_get_online_documents() -> None:
    """
    Test retrieving documents from the online store in local mode.
    """
    n = 10  # number of samples - note: we'll actually double it
    vector_length = 8
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.vector_enabled = True
        # Write some data to two tables
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")

        provider = store._get_provider()

        item_keys = [
            EntityKeyProto(
                join_keys=["item_id"], entity_values=[ValueProto(string_val=str(i))]
            )
            for i in range(n)
        ]
        data = []
        for i, item_key in enumerate(item_keys):
            data.append(
                (
                    item_key,
                    {
                        "Embeddings": ValueProto(
                            float_list_val=FloatListProto(
                                val=np.random.random(
                                    vector_length,
                                )
                            )
                        ),
                        "content": ValueProto(
                            string_val=f"the {i}th sentence with some text"
                        ),
                        "title": ValueProto(string_val=f"Title {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            )

        documents_df = pd.DataFrame(
            {
                "item_id": [str(i) for i in range(n)],
                "Embeddings": [
                    np.random.random(
                        vector_length,
                    )
                    for i in range(n)
                ],
                "content": [f"the {i}th sentence with some text" for i in range(n)],
                "title": [f"Title {i}" for i in range(n)],
                "event_timestamp": [_utc_now() for _ in range(n)],
            }
        )

        print(len(data), documents_df.shape[0])
        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=data,
            progress=None,
        )
        document_table = store._provider._online_store._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' and name like '%_document_embeddings';"
        ).fetchall()

        assert len(document_table) == 1
        document_table_name = document_table[0][0]

        record_count = len(
            store._provider._online_store._conn.execute(
                f"select * from {document_table_name}"
            ).fetchall()
        )
        assert record_count == len(data) * len(document_embeddings_fv.features)
        store.write_to_online_store(
            feature_view_name="document_embeddings",
            df=documents_df,
        )
        record_count = len(
            store._provider._online_store._conn.execute(
                f"select * from {document_table_name}"
            ).fetchall()
        )
        assert record_count == len(data) * len(document_embeddings_fv.features)

        query_embedding = np.random.random(
            vector_length,
        )
        result = store.retrieve_online_documents(
            query=query_embedding,
            top_k=3,
            features=["document_embeddings:Embeddings", "document_embeddings:distance"],
        ).to_dict()

        assert "Embeddings" in result
        assert "distance" in result
        assert len(result["distance"]) == 3


@needs_sqlite_extensions
def test_sqlite_vec_import() -> None:
    db = sqlite3.connect(":memory:")
    db.enable_load_extension(True)
    sqlite_vec.load(db)

    db.execute("""
    create virtual table vec_examples using vec0(
      sample_embedding float[8]
    );
    """)

    db.execute("""
    insert into vec_examples(rowid, sample_embedding)
    values
        (1, '[-0.200, 0.250, 0.341, -0.211, 0.645, 0.935, -0.316, -0.924]'),
        (2, '[0.443, -0.501, 0.355, -0.771, 0.707, -0.708, -0.185, 0.362]'),
        (3, '[0.716, -0.927, 0.134, 0.052, -0.669, 0.793, -0.634, -0.162]'),
        (4, '[-0.710, 0.330, 0.656, 0.041, -0.990, 0.726, 0.385, -0.958]');
    """)

    sqlite_version, vec_version = db.execute(
        "select sqlite_version(), vec_version()"
    ).fetchone()
    print(f"sqlite_version={sqlite_version}, vec_version={vec_version}")

    result = db.execute("""
        select
            rowid,
            distance
        from vec_examples
        where sample_embedding match '[0.890, 0.544, 0.825, 0.961, 0.358, 0.0196, 0.521, 0.175]'
            and k = 2
        order by distance;
    """).fetchall()
    result = [(rowid, round(distance, 2)) for rowid, distance in result]
    assert result == [(2, 2.39), (1, 2.39)]


def test_sqlite_hybrid_search() -> None:
    imdb_sample_data = {
        "Rank": {0: 1, 1: 2, 2: 3, 3: 4, 4: 5},
        "Title": {
            0: "Guardians of the Galaxy",
            1: "Prometheus",
            2: "Split",
            3: "Sing",
            4: "Suicide Squad",
        },
        "Genre": {
            0: "Action,Adventure,Sci-Fi",
            1: "Adventure,Mystery,Sci-Fi",
            2: "Horror,Thriller",
            3: "Animation,Comedy,Family",
            4: "Action,Adventure,Fantasy",
        },
        "Description": {
            0: "A group of intergalactic criminals are forced to work together to stop a fanatical warrior from taking control of the universe.",
            1: "Following clues to the origin of mankind, a team finds a structure on a distant moon, but they soon realize they are not alone.",
            2: "Three girls are kidnapped by a man with a diagnosed 23 distinct personalities. They must try to escape before the apparent emergence of a frightful new 24th.",
            3: "In a city of humanoid animals, a hustling theater impresario's attempt to save his theater with a singing competition becomes grander than he anticipates even as its finalists' find that their lives will never be the same.",
            4: "A secret government agency recruits some of the most dangerous incarcerated super-villains to form a defensive task force. Their first mission: save the world from the apocalypse.",
        },
        "Director": {
            0: "James Gunn",
            1: "Ridley Scott",
            2: "M. Night Shyamalan",
            3: "Christophe Lourdelet",
            4: "David Ayer",
        },
        "Actors": {
            0: "Chris Pratt, Vin Diesel, Bradley Cooper, Zoe Saldana",
            1: "Noomi Rapace, Logan Marshall-Green, Michael Fassbender, Charlize Theron",
            2: "James McAvoy, Anya Taylor-Joy, Haley Lu Richardson, Jessica Sula",
            3: "Matthew McConaughey,Reese Witherspoon, Seth MacFarlane, Scarlett Johansson",
            4: "Will Smith, Jared Leto, Margot Robbie, Viola Davis",
        },
        "Year": {0: 2014, 1: 2012, 2: 2016, 3: 2016, 4: 2016},
        "Runtime (Minutes)": {0: 121, 1: 124, 2: 117, 3: 108, 4: 123},
        "Rating": {0: 8.1, 1: 7.0, 2: 7.3, 3: 7.2, 4: 6.2},
        "Votes": {0: 757074, 1: 485820, 2: 157606, 3: 60545, 4: 393727},
        "Revenue (Millions)": {0: 333.13, 1: 126.46, 2: 138.12, 3: 270.32, 4: 325.02},
        "Metascore": {0: 76.0, 1: 65.0, 2: 62.0, 3: 59.0, 4: 40.0},
    }
    df = pd.DataFrame(imdb_sample_data)
    db = sqlite3.connect(":memory:")

    cur = db.cursor()

    cur.execute(
        'create virtual table imdb using fts5(title, description, genre, rating, tokenize="porter unicode61");'
    )
    cur.executemany(
        "insert into imdb (title, description, genre, rating) values (?,?,?,?);",
        df[["Title", "Description", "Genre", "Rating"]].to_records(index=False),
    )
    db.commit()

    query = "Prom"
    res = cur.execute(f"""select title, description, genre, rating, rank
                          from imdb
                          where title MATCH "{query}*"
                          ORDER BY rank
                          limit 5""").fetchall()
    assert len(res) == 1
    assert res[0][0] == "Prometheus"

    q = "(title : the OR of) AND (genre: Action OR Comedy)"
    res_df = pd.read_sql_query(
        f"""
    select
        rowid,
        title,
        description,
        bm25(imdb, 10.0, 5.0)
    from imdb
    where imdb MATCH "{q}"
    ORDER BY bm25(imdb, 10.0, 5.0)
    limit 5
    """,
        db,
    )
    res_df["rowid"].tolist() == [1, 4, 5]
    res_df["title"].tolist() == ["Guardians of the Galaxy", "Sing", "Suicide Squad"]


@needs_sqlite_extensions
def test_sqlite_get_online_documents_v2() -> None:
    """Test retrieving documents using v2 method with vector similarity search."""
    n = 10
    vector_length = 8
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.vector_enabled = True
        store.config.entity_key_serialization_version = 3
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")

        provider = store._get_provider()

        # Create test data
        item_keys = [
            EntityKeyProto(
                join_keys=["item_id"], entity_values=[ValueProto(int64_val=i)]
            )
            for i in range(n)
        ]
        data = []
        for i, item_key in enumerate(item_keys):
            data.append(
                (
                    item_key,
                    {
                        "Embeddings": ValueProto(
                            float_list_val=FloatListProto(
                                val=[float(x) for x in np.random.random(vector_length)]
                            )
                        ),
                        "content": ValueProto(
                            string_val=f"the {i}th sentence with some text"
                        ),
                        "title": ValueProto(string_val=f"Title {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            )

        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=data,
            progress=None,
        )

        # Test vector similarity search
        query_embedding = [float(x) for x in np.random.random(vector_length)]
        result = store.retrieve_online_documents_v2(
            features=[
                "document_embeddings:Embeddings",
                "document_embeddings:content",
                "document_embeddings:title",
            ],
            query=query_embedding,
            top_k=3,
        ).to_dict()

        assert "Embeddings" in result
        assert "content" in result
        assert "title" in result
        assert "distance" in result
        assert ["1th sentence with some text" in r for r in result["content"]]
        assert ["Title " in r for r in result["title"]]
        assert len(result["distance"]) == 3


def test_sqlite_get_online_documents_v2_search() -> None:
    """Test retrieving documents using v2 method with key word search"""
    n = 10
    vector_length = 8
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.text_search_enabled = True
        store.config.entity_key_serialization_version = 3
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")

        provider = store._get_provider()

        # Create test data
        item_keys = [
            EntityKeyProto(
                join_keys=["item_id"], entity_values=[ValueProto(int64_val=i)]
            )
            for i in range(n)
        ]
        data = []
        for i, item_key in enumerate(item_keys):
            data.append(
                (
                    item_key,
                    {
                        "Embeddings": ValueProto(
                            float_list_val=FloatListProto(
                                val=[float(x) for x in np.random.random(vector_length)]
                            )
                        ),
                        "content": ValueProto(
                            string_val=f"the {i}th sentence with some text"
                        ),
                        "title": ValueProto(string_val=f"Title {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            )

        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=data,
            progress=None,
        )

        # Test vector similarity search
        # query_embedding = [float(x) for x in np.random.random(vector_length)]
        result = store.retrieve_online_documents_v2(
            features=[
                "document_embeddings:Embeddings",
                "document_embeddings:content",
                "document_embeddings:title",
            ],
            query_string="(content: 5) OR (title: 1) OR (title: 3)",
            top_k=3,
        ).to_dict()

        assert "Embeddings" in result
        assert "content" in result
        assert "title" in result
        assert "distance" in result
        assert ["1th sentence with some text" in r for r in result["content"]]
        assert ["Title " in r for r in result["title"]]
        assert len(result["distance"]) == 2
        assert result["distance"] == [-1.8458267450332642, -1.8458267450332642]
