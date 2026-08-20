from abc import ABC, abstractmethod
from typing import Protocol
import typing


class ExportPlugin(Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class CVSExportPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("CVS Output:\n")
        print(",".join(value for _, value in data))


class JSONExportPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("JSON Output\n")
        parts = [f'"item_{rank}": "{value}"' for rank, value in data]
        print("{" + ", ".join(parts) + "}")

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for proc in self._processors:
            collected: list[tuple[int, str]] = []
            for _ in range(nb):



class DataProcessor(ABC):
    display_name: str = "Data Processor"

    def __init__(self) -> None:
        self._storage: list[str] = []
        self._total: int = 0

    @abstractmethod
    def validate(self, data: typing.Any) -> bool:
        ...

    @abstractmethod
    def ingest(self, data: typing.Any) -> None:
        ...

    def output(self) -> tuple[int, str]:
        rank = self._total - len(self._storage)
        value = self._storage.pop(0)
        return (rank, value)

    def stats(self) -> tuple[int, int]:
        return (self._total, len(self._storage))


class NumericProcessor(DataProcessor):
    display_name: str = "Numeric Processor"

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, bool):
            return False
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list):
            if not data:
                return False
            return all(isinstance(i, (int, float))
                       and not isinstance(i, bool) for i in data)
        return False

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        items = data if isinstance(data, list) else [data]
        for item in items:
            self._storage.append(str(item))
            self._total += 1


class TextProcessor(DataProcessor):
    display_name: str = "Text Processor"

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            if not data:
                return False
            return all(isinstance(i, str) for i in data)
        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError("Imperor text data")
        items = data if isinstance(data, list) else [data]
        for item in items:
            self._storage.append(item)
            self._total += 1


class LogProcessor(DataProcessor):
    display_name: str = "Log Processor"

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, dict):
            if not data:
                return False
            return all(isinstance(k, str) and isinstance(v, str)
                       for k, v in data.items())
        if isinstance(data, list):
            if not data:
                return False
            return all(
                isinstance(item, dict) and item
                and all(isinstance(k, str) and isinstance(v, str)
                        for k, v in item.items())
                for item in data)
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise ValueError("Improper log data")
        items = data if isinstance(data, list) else [data]
        for item in items:
            self._storage.append(f"{item['log_level']}: {item['log_message']}")
            self._total += 1


class DataStream:
    def __init__(self) -> None:
        self._processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self._processors.append(proc)

    def process_stream(self, stream: list[typing.Any]) -> None:
        for element in stream:
            for proc in self._processors:
                if proc.validate(element):
                    proc.ingest(element)
                    break
            else:
                print(f"DataStream error - Can't process element in "
                      f"stream: {element}")

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self._processors:
            print("No processor found, no data")
            return
        for proc in self._processors:
            total, remaining = proc.stats()
            print(f"{proc.display_name}: total {total} items processed, "
                  f"remaining {remaining} on processor")

