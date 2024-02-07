import concurrent
import concurrent.futures
import logging
from abc import abstractmethod, ABCMeta
from concurrent.futures import as_completed

import psycopg2
import psycopg2.extras

logger = logging.getLogger(__name__)


class DBConnector(metaclass=ABCMeta):
    _instance = None

    def __new__(cls, _from, _to):
        if cls._instance is None:
            cls._instance = super(DBConnector, cls).__new__(cls)
        return cls._instance

    @abstractmethod
    def connect_from(self): pass

    @abstractmethod
    def disconnect_from(self): pass

    @abstractmethod
    def connect_to(self): pass

    @abstractmethod
    def disconnect_to(self): pass


class PostgresSQLCon(DBConnector):
    def __init__(self, _from, _to):

        self.from_conn = None
        self.to_conn = None

        self.from_uri = _from.get("uri", "")
        self.from_db_name = _from.get("db_name", "")
        self.from_db_schema = _from.get("db_schema", "")
        self.from_username = _from.get("username", "")
        self.from_password = _from.get("password", "")
        self.from_port = _from.get("port", 5432)
        self.from_connected = False

        self.to_uri = _to.get("uri", "")
        self.to_db_name = _to.get("db_name", "")
        self.to_db_schema = _to.get("db_schema", "")
        self.to_username = _to.get("username", "")
        self.to_password = _to.get("password", "")
        self.to_port = _to.get("port", 5432)
        self.to_connected = False

    def connect_from(self):
        try:
            self.from_conn = psycopg2.connect(dbname=self.from_db_name,
                                              user=self.from_username,
                                              password=self.from_password,
                                              host=self.from_uri,
                                              port=self.from_port)
        except Exception as err:
            print(err)

        if self.from_conn:
            self.from_connected = True
            print(f'Connected to : '
                  f'{self.from_uri}:{self.from_port}/{self.from_db_name}/{self.from_db_schema} : '
                  f'{self.from_port}')
        else:
            print(f'Unable to connect to : '
                  f'{self.from_uri}:{self.from_port}/{self.from_db_name}/{self.from_db_schema} : '
                  f'{self.from_port}')

        return self.from_conn

    def disconnect_from(self):
        self.from_conn.close()
        self.from_conn = None
        self.from_connected = False
        print('Disconnected from the source database')

    def get_tables_from(self):
        if self.is_connected_from():
            cursor = self.from_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            schemas = self.from_db_schema.split(",")
            schemas = ', '.join(f"'{w}'" for w in schemas).replace(" ", "")
            cursor.execute(f"SELECT table_schema, table_name FROM information_schema.tables "
                           f"WHERE table_schema IN ({schemas}) ORDER BY table_schema, table_name")
            tables = cursor.fetchall()
            cursor.close()
            return tables
        return None

    def get_tree_from(self):
        tree = self.get_tables_from()
        return tree

    def is_connected_from(self):
        return self.from_connected

    def connect_to(self):
        try:
            self.to_conn = psycopg2.connect(dbname=self.to_db_name,
                                            user=self.to_username,
                                            password=self.to_password,
                                            host=self.to_uri,
                                            port=self.to_port)
        except Exception as err:
            print(err)

        if self.to_conn:
            self.to_connected = True
            print(f'Connected to : '
                  f'{self.to_uri}:{self.to_port}/{self.to_db_name}/{self.to_db_schema} : '
                  f'{self.to_port}')

        else:
            print(f'Unable to connect : '
                  f'{self.to_uri}:{self.to_port}/{self.to_db_name}/{self.to_db_schema} : '
                  f'{self.to_port}')
        return self.to_conn

    def disconnect_to(self):
        self.to_conn.close()
        self.to_conn = None
        self.to_connected = False
        print('Disconnected from the destination database')

    def get_tables_to(self):
        if self.is_connected_to():
            cursor = self.to_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            schemas = self.to_db_schema.split(",")
            schemas = ', '.join(f"'{w}'" for w in schemas).replace(" ", "")
            cursor.execute(f"SELECT table_schema, table_name FROM information_schema.tables "
                           f"WHERE table_schema IN ({schemas}) ORDER BY table_schema, table_name")
            tables = cursor.fetchall()
            cursor.close()
            return tables
        return None

    def get_tree_to(self):
        tree = self.get_tables_to()
        return tree

    def is_connected_to(self):
        return self.to_connected

    def migrate(self):
        tree_from = self.get_tree_from()
        tree_to = self.get_tree_to()
        if not tree_from or not tree_to:
            return

        print("Processing {}.{}".format(self.from_db_name, self.from_db_schema))
        for table in tree_from:
            with self.from_conn.cursor() as cursor:
                if table['table_name'] == "db_metadata":
                    return
                try:
                    table_desc = '{}.{}'.format(table['table_schema'], table['table_name'])
                    print(table_desc)
                    cursor.execute(f"select * from {table_desc}")
                    dict_rows = cursor.fetchall()
                    columns = [column[0] for column in cursor.description]
                    for row in dict_rows:
                        dict_table_row = dict(zip(columns, row))
                        # print(dict_table_row)
                except Exception as err:
                    print("proces_tables : {}".format(err))
                    self.from_conn.rollback()  # due to 'current transaction is aborted' error

        print("Processing {}.{}".format(self.to_db_name, self.to_db_schema))
        for table in tree_to:
            with self.to_conn.cursor() as cursor:
                if table['table_name'] == "db_metadata":
                    return
                try:
                    table_desc = '{}.{}'.format(table['table_schema'], table['table_name'])
                    print(table_desc)
                    cursor.execute(f"select * from {table_desc}")
                    dict_rows = cursor.fetchall()
                    columns = [column[0] for column in cursor.description]
                    for row in dict_rows:
                        dict_table_row = dict(zip(columns, row))
                        # print(dict_table_row)
                except Exception as err:
                    print("proces_tables : {}".format(err))
                    self.to_conn.rollback()  # due to 'current transaction is aborted' error

    def migrate_async(self):
        def make_request():
            return self.migrate()

        with concurrent.futures.ThreadPoolExecutor() as executor:
            future = executor.submit(make_request)
            for completed_future in as_completed([future]):
                return_value = completed_future.result()
                return return_value

    def migrate_tables(self):
        if not self.from_conn:
            self.connect_from()
        if not self.to_conn:
            self.connect_to()

        if self.from_conn and self.to_conn:
            self.migrate_async()
