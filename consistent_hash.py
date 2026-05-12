import hashlib
import bisect

class ConsistentHashRing:
    def __init__(self, nodes: list[str], vnodes: int = 150):
        self.vnodes = vnodes
        self.ring = {}          # hash_position -> node_name
        self.sorted_keys = []   # sorted list of all hash positions

        for node in nodes:
            self.add_node(node)
            
    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16)
    
    def add_node(self, node: str):
        for i in range(self.vnodes):
            virtual_key = f"{node}:vnode:{i}"
            h = self._hash(virtual_key)
            self.ring[h] = node
            bisect.insort(self.sorted_keys, h)
            
    def remove_node(self, node: str):
        for i in range(self.vnodes):
            virtual_key = f"{node}:vnode:{i}"
            h = self._hash(virtual_key)
            del self.ring[h]
            idx = bisect.bisect_left(self.sorted_keys, h)
            self.sorted_keys.pop(idx)
            
    def get_node(self, player_id: str) -> str:
        if not self.ring:
            raise Exception("No nodes in ring")

        h = self._hash(player_id)
        
        # Find the first vnode position >= h
        idx = bisect.bisect(self.sorted_keys, h)
        
        # Wrap around — if h is past the last point, go back to position 0
        if idx == len(self.sorted_keys):
            idx = 0
        
        return self.ring[self.sorted_keys[idx]]
    
    def distribution(self, player_ids: list[str]) -> dict:
        result = {}
        for pid in player_ids:
            node = self.get_node(pid)
            result[node] = result.get(node, 0) + 1
        return result