from abc import ABC, abstractmethod
from typing import List, Dict
from pyspark.sql import SparkSession, DataFrame
import time



class Step(ABC):
    def __init__(self, name: str):
        self.name = name

    @abstractmethod
    def execute(
        self,
        spark: SparkSession,
        dfs: Dict[str, DataFrame]
    ) -> Dict[str, DataFrame]:
        pass

class Pipeline:
    def __init__(self, spark: SparkSession, steps: List[Step], debug: bool = False):
        self.spark = spark
        self.steps = steps
        self.debug = debug

    def run(self):
        # dfs now holds lists of DataFrames per key to support multiple versions
        dfs: Dict[str, DataFrame] = {}

        self.start_time = time.time()

        for step in self.steps:
            print(f'Running step {step.name}')
            dfs = step.execute(self.spark, dfs)

            if self.debug:
                for key, df in dfs.items():
                    print(f"The following DataFrames are available for key '{key}'")
                    df.show(5)

        
        self.end_time = time.time()
        self.total_time = self.end_time - self.start_time
        print(f'Job ran  for {self.total_time} seconds')

        return dfs












   
