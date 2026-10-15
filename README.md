# Tweet Archives Unleashed Toolkit (twut)

[![Maven Central](https://img.shields.io/maven-central/v/io.archivesunleashed/twut)](https://central.sonatype.com/artifact/io.archivesunleashed/twut)
[![LICENSE](https://img.shields.io/badge/license-Apache-blue.svg?style=flat)](https://www.apache.org/licenses/LICENSE-2.0)
[![Contribution Guidelines](http://img.shields.io/badge/CONTRIBUTING-Guidelines-blue.svg)](./CONTRIBUTING.md)

An open-source toolkit for analyzing Twitter data with Apache Spark, from Scala
or Python.

twut adds methods to Spark DataFrames for common tasks with tweet
collections: extracting IDs, text, users, hashtags, URLs, and media URLs;
filtering out retweets, sensitive tweets, or non-verified users; and finding
the most retweeted tweets.

```python
df = spark.read.json("tweets.jsonl")

df.removeRetweets().hashtags().groupBy("hashtags").count().orderBy("count", ascending=False).show()
```

It works with line-oriented JSON from the Twitter v1.1 API, and with
flattened line-oriented JSON from the Twitter v2 API (as produced by
`twarc2 flatten`). twut detects which one you have.

## Requirements

- Java 11 or 17
- [Apache Spark](https://spark.apache.org/downloads.html) 3.5 (Scala 2.12 build)
- Python 3.8 or later, for PySpark

## Getting started

Use twut from the Spark shell (Scala) or PySpark (Python). Releases are on
[Maven Central](https://central.sonatype.com/artifact/io.archivesunleashed/twut)
and the [releases page](https://github.com/archivesunleashed/twut/releases).

### Spark shell (Scala)

Have Spark fetch the package from Maven Central:

```
$ spark-shell --packages "io.archivesunleashed:twut:1.1.0"
```

Or download the JAR from the
[latest release](https://github.com/archivesunleashed/twut/releases) and pass
it in:

```
$ spark-shell --jars /path/to/twut-1.1.0-fatjar.jar
```

Then:

```scala
import io.archivesunleashed._

val df = spark.read.json("tweets.jsonl")
df.hashtags.show(10, false)
```

### PySpark (Python)

The Python API is a separate ZIP file and doesn't need the JAR. Download
`twut.zip` from the
[latest release](https://github.com/archivesunleashed/twut/releases) and pass
it in:

```
$ pyspark --py-files /path/to/twut.zip
```

Then:

```python
from twut import *

df = spark.read.json("tweets.jsonl")
df.hashtags().show(10, False)
```

If Spark should use a particular Python installation, set
`PYSPARK_PYTHON` (and `PYSPARK_DRIVER_PYTHON` for the shell itself) to its
path before starting PySpark.

## Documentation

The [usage guide](docs/usage.md) covers every method, with examples in Scala
and Python, what each one returns for v1.1 and v2 data, and how to save
results. If you're upgrading, see
[Upgrading from 1.1.0](docs/usage.md#upgrading-from-110).

## Building from source

You need Java 11 or 17 and Maven.

```
$ mvn clean package
```

This runs the Scala tests and produces:

- `target/twut-<version>.jar` and `target/twut-<version>-fatjar.jar` for
  `spark-shell --jars`
- `target/twut.zip` for `pyspark --py-files`

Spark and Scala are `provided` dependencies, so neither JAR bundles them;
your Spark installation supplies them at runtime.

To run the Python tests, install PySpark and pytest, then:

```
$ pip install pyspark==3.5.9 pytest
$ pytest src/test/python
```

Code is formatted with [scalafmt](https://scalameta.org/scalafmt/) (Scala)
and [black](https://black.readthedocs.io/) and
[isort](https://pycqa.github.io/isort/) (Python), and CI checks all three:

```
$ scalafmt --test
$ black --check src/main/python src/test/python
$ isort -c src/main/python src/test/python
```

## License

Licensed under the [Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0).

## Acknowledgments

This work is primarily supported by the [Andrew W. Mellon Foundation](https://mellon.org/). Other financial and in-kind support comes from the [Social Sciences and Humanities Research Council](http://www.sshrc-crsh.gc.ca/), [Compute Canada](https://www.computecanada.ca/), the [Ontario Ministry of Research, Innovation, and Science](https://www.ontario.ca/page/ministry-research-innovation-and-science), [York University Libraries](https://www.library.yorku.ca/web/), [Start Smart Labs](http://www.startsmartlabs.com/), and the [Faculty of Arts](https://uwaterloo.ca/arts/) and [David R. Cheriton School of Computer Science](https://cs.uwaterloo.ca/) at the [University of Waterloo](https://uwaterloo.ca/).

Any opinions, findings, and conclusions or recommendations expressed are those of the researchers and do not necessarily reflect the views of the sponsors.
