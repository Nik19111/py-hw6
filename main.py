"""
Домашнее задание: параллельное программирование.
Многопоточная загрузка данных с DummyJSON с использованием ThreadPoolExecutor.

Задания:
01. В классе, который получает данные с DummyJSON, реализовать
    многопоточную загрузку данных с использованием ThreadPoolExecutor.
02. При обработке данных с ThreadPooExecutor:
    - Использовать метод, который будет принимать функцию скачивания
      данных по категориям.
    - Разделить весь список на пакеты, используя обычное разделение
      списка (или итератор, если он установлен вручную).
03. Написать метод:
    - Принимающий массив категорий, по которым необходимо получить данные.
    - Осуществляющий многопоточное скачивание этих данных.
"""

import json
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

BASE_URL = "https://dummyjson.com/products/category/{category}"


class Model(ABC):
    """Базовый класс модели данных с абстрактными методами."""

    @abstractmethod
    def download(self, categories):
        """Получение информации с веб-сайта.

        Принимает массив категорий, по которым нужно загрузить данные.
        """

    @abstractmethod
    def to_dict(self, data):
        """Преобразование данных с сайта в словарь."""


class Loader(Model):
    """Класс-наследник для получения данных с DummyJSON.

    Реализован как синглтон: повторный вызов Loader() возвращает
    тот же самый объект.
    """

    _instance = None
    _initialized = False

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, max_workers: int = 4, batch_size: int = 2):
        # Защита от повторной инициализации при повторном создании синглтона
        if self._initialized:
            return
        self.max_workers = max_workers      # сколько потоков в пуле
        self.batch_size = batch_size        # размер пакета категорий
        self._initialized = True

    # ----- сервисные методы -----

    @staticmethod
    def split_batches(categories, batch_size):
        """Разделение списка категорий на пакеты заданного размера.

        Используется обычное разделение списка на срезы.
        """
        return [
            categories[i:i + batch_size]
            for i in range(0, len(categories), batch_size)
        ]

    def _fetch_category(self, category: str):
        """Скачивание товаров одной категории.

        Выполняется в отдельном потоке из пула ThreadPoolExecutor.
        """
        url = BASE_URL.format(category=category)
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        products = response.json().get("products", [])
        return category, products

    # ----- реализация абстрактных методов -----

    def download(self, categories):
        """Многопоточная загрузка данных по категориям с пакетной обработкой.

        1. Список категорий делится на пакеты.
        2. Пакеты обрабатываются последовательно.
        3. Внутри пакета категории скачиваются параллельно потоками пула.
        """
        batches = self.split_batches(list(categories), self.batch_size)
        all_products = []

        for batch_num, batch in enumerate(batches, start=1):
            print(f"Пакет {batch_num} обработан: {batch}")

            with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                # Отправляем функцию скачивания в пул для каждой категории пакета
                futures = [
                    executor.submit(self._fetch_category, category)
                    for category in batch
                ]
                for future in as_completed(futures):
                    _, products = future.result()
                    all_products.extend(products)

        return all_products

    def to_dict(self, data):
        """Преобразование данных с сайта в словарь.

        Ключ — категория, значение — список товаров этой категории.
        """
        result = {}
        for product in data:
            category = product.get("category", "unknown")
            result.setdefault(category, []).append(product)
        return result


def main():
    loader = Loader()
    same_loader = Loader()  # повторное создание — вернётся тот же объект
    print(f"Синглтон работает: {loader is same_loader}")

    categories = [
        "beauty",
        "fragrances",
        "furniture",
        "groceries",
        "home-decoration",
        "kitchen-accessories",
    ]
    print(f"Категорий: {len(categories)}")

    # Многопоточная пакетная загрузка
    products = loader.download(categories)
    print(f"Загружено товаров: {len(products)}")

    # Преобразование в словарь
    data_dict = loader.to_dict(products)
    print(f"Категорий в словаре: {len(data_dict)}")

    sample = next(iter(data_dict))
    print(f"Пример ({sample}): {len(data_dict[sample])} товаров")

    with open("products.json", "w", encoding="utf-8") as f:
        json.dump(data_dict, f, ensure_ascii=False, indent=2)
    print("Результат сохранён в products.json")


if __name__ == "__main__":
    main()
