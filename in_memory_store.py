class InMemoryStore:
    def __init__(self):
        self.store = {}

    def get(self, key):
        return self.store.get(key)

    def set(self, key, value):
        self.store[key] = value

    def pop(self, key, default=None):
        return self.store.pop(key, default)
