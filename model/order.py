import json
import uuid
from dataclasses import dataclass, asdict

@dataclass
class Order:
    order_id: str
    customer_id: str
    item_id: str
    amount: float

    def to_json(self) -> str:
        return json.dumps(asdict(self))
    
    @staticmethod
    def from_json(data: str) -> 'Order':
        return Order(**json.loads(data))