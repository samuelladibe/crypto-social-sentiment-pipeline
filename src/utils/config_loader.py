import yaml
import os

class ConfigLoader:
    def __init__(self, config_path="config"):
        self.config_path = config_path
    
    def load_kafka_config(self):
        return self._load_yaml("kafka.yml")
    
    def load_symbols_config(self):
        return self._load_yaml("symbols.yml")
    
    def _load_yaml(self, filename):
        filepath = os.path.join(self.config_path, filename)
        try:
            with open(filepath, 'r') as file:
                return yaml.safe_load(file)
        except FileNotFoundError:
            raise Exception(f"Config file not found: {filepath}")
        except yaml.YAMLError as e:
            raise Exception(f"Error parsing YAML file {filename}: {e}")

# Singleton instance
config_loader = ConfigLoader()