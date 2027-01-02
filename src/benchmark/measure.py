"""
    Functions to benchmark the distributed algorithms, gathering the executors
parameters and computing the relevant quantities: 
    - Time 
"""

import csv
import functools
import os
import time

from sparkmeasure import (
    StageMetrics,  # I found this library https://github.com/lucacanali/sparkMeasure 
)

_run = {"sm": None, "path": "", "info": {}}



def start(spark):
    """Starts the StageMetrics objects so it starts recording the measurements from spark,
    this function should be called after initializating a spark run 

    Parameters
    ----------
    spark : SparkSession
        SparkSession object of the current session

    """
    _run["sm"] = StageMetrics(spark)

def _set_run(path: str, **info):
    """Sets parameters of the measuring run

    Parameters
    ----------
    path : str
        Path where the measured parameters should be stored (include name and format)
    **info
        Extra parameters about the function beeing measured like the number of
        iterations, the number of centers, etc 

    """
    _run["path"], _run["info"] = path, info

def measuring(name: str, is_spark=True):
    """Decorator for measuring the different functions during a spark session

    Parameters
    ----------
    is_spark : Boolean
        Weather is a function running inside spark or not
    name : str
        Name of the function or process, it is stored as an extra parameter when saving
        the file

    Returns
    -------
    results
        Returns the results of the function being wrapped and save the metrics of spark
        into a file
    """
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            if is_spark:
                _run["sm"].begin()
            t0 = time.perf_counter()
            results = func(*args,**kwargs)
            wall_t = time.perf_counter()-t0 # Wall time in seconds 
            if is_spark:
                _run["sm"].end()
                metrics = _run["sm"].aggregate_stagemetrics() #This returns a dictionary of all the metrics 
            if _run["path"]:
                _save({**_run["info"], "name":name, "wall_t_s":wall_t, **metrics})
            return results
        return wrapper
    return decorator 

def _save(row):
    """Save the metrics (not the results) after each run of a function as a row, if
    columns differ from the ones in an existing file it will raise an error and should
    use a new file 

    Parameters
    ----------
    row : dic 
        Dictionary containig the metrics, name and extra information of a process

    """
    path = _run["path"]
    new = not os.path.exists(path)
    if new:
        columns = list(row)
    else:
        with open(path, newline="") as f:
            columns = next(csv.reader(f))      # the header already in the file
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns)
        if new:
            w.writeheader()
        w.writerow(row)
