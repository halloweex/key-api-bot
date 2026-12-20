"""Repository mixins for DuckDBStore."""
from .customers import CustomersMixin
from .expenses import ExpensesMixin
from .financial import FinancialMixin
from .goals import GoalsMixin
from .inventory import InventoryMixin
from .margin import MarginMixin
from .products_intel import ProductsIntelMixin
from .revenue import RevenueMixin
from .traffic import TrafficMixin
from .users import UsersMixin

__all__ = [
    "CustomersMixin",
    "ExpensesMixin",
    "FinancialMixin",
    "GoalsMixin",
    "InventoryMixin",
    "MarginMixin",
    "ProductsIntelMixin",
    "RevenueMixin",
    "TrafficMixin",
    "UsersMixin",
]
