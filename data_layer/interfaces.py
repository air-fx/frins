from abc import ABC, abstractmethod
from typing import Any


class DataSource(ABC):
    @abstractmethod
    def read_accounts(self) -> Any:
        pass

    @abstractmethod
    def read_policy_transactions(self) -> Any:
        pass

    @abstractmethod
    def read_contacts(self) -> Any:
        pass

    @abstractmethod
    def read_drivers(self) -> Any:
        pass

    @abstractmethod
    def read_vehicles(self) -> Any:
        pass

    @abstractmethod
    def read_addresses(self) -> Any:
        pass

    @abstractmethod
    def read_locations(self) -> Any:
        pass

    @abstractmethod
    def read_payment_methods(self) -> Any:
        pass


class DataSink(ABC):
    @abstractmethod
    def write_vertices(self, vertices: Any, path: str) -> None:
        pass

    @abstractmethod
    def write_edges(self, edges: Any, path: str) -> None:
        pass

    @abstractmethod
    def write_component_assignments(self, components: Any, path: str) -> None:
        pass

    @abstractmethod
    def write_fraud_scores(self, scores: Any, path: str) -> None:
        pass

    @abstractmethod
    def read_vertices(self, path: str) -> Any:
        pass

    @abstractmethod
    def read_edges(self, path: str) -> Any:
        pass
