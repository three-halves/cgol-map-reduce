from pyspark.sql import SparkSession

if __name__ == "__main__":
    # create Spark context with necessary configuration
    ss = SparkSession.builder.appName("sc_pp_cls").getOrCreate()
    sc = ss.sparkContext
    # sc = SparkContext("local","PySpark Word Count Exmaple")
    
    # read data from text file and split each line into words
    words = sc.textFile("README.md").flatMap(lambda line: line.split(" "))
    # count the occurrence of each word
    wordCounts = words.map(lambda word: (word, 1)).reduceByKey(lambda a,b:a +b)
    # save the counts to output
    wordCounts.saveAsTextFile("Wordcnt.output")