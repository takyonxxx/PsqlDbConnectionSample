from db_connector import PostgresSQLCon

if __name__ == '__main__':

    # old via core db
    config_from_data = {
        "uri": "10.10.16.51",
        "db_name": "subscription_stage",
        "db_schema": "iys",
        "username": "yugabyte",
        "password": "",
        "port": 5433
    }

    # new via core db
    config_to_data = {
        "uri": "10.10.15.245",
        "db_name": "via_stg_db",
        "db_schema": "core",
        "username": "via_db_stg",
        "password": "2b4m0;q,hM/J",
        "port": 5000
    }

    db_adaptor = PostgresSQLCon(config_from_data, config_to_data)
    db_adaptor.migrate_tables()
    if db_adaptor.is_connected_from():
        db_adaptor.disconnect_from()
    if db_adaptor.is_connected_to():
        db_adaptor.disconnect_to()
