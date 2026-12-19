import os 
import yaml 

dir = os.path.dirname(__file__)
# ---------------------------------- LOADING CONFIG ----------------------------------
default_config_path = os.path.join(dir, 'config.yaml')
# ---------------------------------- LOADING METADATA ----------------------------------
default_metadata_path = os.path.join(dir, 'tables_metadata.yaml')

cache = {}

def load(path):
    if path not in cache:
        if not os.path.exists(path):
            raise FileNotFoundError(f"File Not Found: {path}")
        else:
            with open(path,'r') as f:
                cache[path] = yaml.safe_load(f)

    return cache[path]    



def load_config(path = None):
    return load(path or default_config_path)

def load_metadata(path = None):
    return load(path or default_metadata_path)