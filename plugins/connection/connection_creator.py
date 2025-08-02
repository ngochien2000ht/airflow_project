import yaml
from airflow.models import Connection
from airflow.utils.session import provide_session
from airflow.configuration import conf
import os
import json
import re

def load_connections_from_yaml(file_path):
    def env_var_constructor(loader, node):
        value = loader.construct_scalar(node)
        env_var = re.match(r'\${(.+)}', value)
        if env_var:
            return os.getenv(env_var.group(1), value)
        return value

    yaml.add_implicit_resolver("!env_var", re.compile(r'\${.+}'))
    yaml.add_constructor("!env_var", env_var_constructor)
    with open(file_path, 'r') as file:
        return yaml.load(file, Loader=yaml.FullLoader)

@provide_session
def create_connections(session=None):
    config_file = os.path.join(conf.get('core', 'dags_folder'), '..', 'config', 'connection_config.yml')
    connections_config = load_connections_from_yaml(config_file)

    for conn_type, connections in connections_config.items():
        for conn in connections:
            conn_id = conn['conn_id']
            existing_conn = session.query(Connection).filter(Connection.conn_id == conn_id).first()

            # Convert extra to JSON string if it's a dict
            extra = conn.get('extra', {})
            if isinstance(extra, dict):
                extra = json.dumps(extra)

            if existing_conn:
                print(f"Connection {conn_id} already exists. Updating...")
                for key, value in conn.items():
                    if key != 'conn_id':
                        if key == 'extra':
                            setattr(existing_conn, key, extra)
                        else:
                            setattr(existing_conn, key, value)
            else:
                print(f"Creating new connection: {conn_id}")
                conn_params = {
                    'conn_id': conn_id,
                    'conn_type': conn['conn_type'],
                    'host': conn['host'],
                    'login': conn['login'],
                    'password': conn['password'],
                    'port': conn['port'],
                    'extra': extra
                }

                if conn.get('schema'):
                    conn_params['schema'] = conn['schema']

                new_conn = Connection(**conn_params)
                session.add(new_conn)

    session.commit()
    print("Connections created/updated successfully")

if __name__ == "__main__":
    create_connections()