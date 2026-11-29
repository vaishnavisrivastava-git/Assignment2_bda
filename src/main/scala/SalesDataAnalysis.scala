
import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

import java.io.{File, PrintWriter}



object SalesDataAnalysis {

  
  // STEP 1: CREATE SALES DATASET
 

  def createSalesDataset(csvPath: String): Unit = {

    println("\n" + "=" * 75)
    println("STEP 1: CREATING SALES DATASET")
    println("=" * 75)

    val file = new File(csvPath)

    file.getParentFile.mkdirs()

    val writer = new PrintWriter(file)

    try {

      // CSV Header
      writer.println(
        "TransactionID,ProductName,Category,StoreLocation,QuantitySold,UnitPrice,TransactionDate"
      )

      // Product information
      val products = Array(
        ("Laptop", "Electronics", 65000.0),
        ("Smartphone", "Electronics", 25000.0),
        ("Headphones", "Electronics", 2000.0),
        ("Office Chair", "Furniture", 4500.0),
        ("Office Desk", "Furniture", 8000.0),
        ("Notebook", "Stationery", 100.0),
        ("Pen", "Stationery", 20.0),
        ("Monitor", "Electronics", 12000.0),
        ("Keyboard", "Electronics", 1500.0),
        ("Mouse", "Electronics", 700.0)
      )

      val locations = Array(
        "Delhi",
        "Mumbai",
        "Bengaluru",
        "Chennai",
        "Hyderabad"
      )

      // Generate 47 valid transactions
      for (i <- 1 to 47) {

        val product = products((i - 1) % products.length)

        val transactionID = i

        val productName = product._1
        val category = product._2

        val location = locations((i - 1) % locations.length)

        val quantity = (i % 8) + 1

        val unitPrice = product._3 + ((i % 3) * 100.0)

        val month = ((i - 1) % 12) + 1
        val day = ((i - 1) % 28) + 1

        val date = f"2026-$month%02d-$day%02d"

        writer.println(
          s"$transactionID,$productName,$category,$location,$quantity,$unitPrice,$date"
        )
      }

      // Transaction 48: Missing product name
      writer.println(
        "48,,Electronics,Delhi,2,25000.0,2026-11-20"
      )

      // Transaction 49: Invalid quantity
      writer.println(
        "49,Smartphone,Electronics,Mumbai,abc,25000.0,2026-11-21"
      )

      // Transaction 50: Invalid negative unit price
      writer.println(
        "50,Office Chair,Furniture,Chennai,2,-4500.0,2026-11-22"
      )

    } finally {
      writer.close()
    }

    println("Dataset created successfully!")
    println("Total CSV records: 50")
    println("CSV file location: " + file.getAbsolutePath)
  }


 
  // MAIN APPLICATION
 
  def main(args: Array[String]): Unit = {

    
    // STEP 2: INITIALIZE SPARK SESSION
   

    val spark = SparkSession.builder()
      .appName("Sales Data Processing and Business Intelligence")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.ui.port", "4040")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    try {

      println("\n")
      println("*" * 75)
      println("       SALES DATA PROCESSING AND BUSINESS INTELLIGENCE")
      println("*" * 75)

      println("\nSpark Version: " + spark.version)
      println("Application Name: " +
        spark.sparkContext.appName)

      println("Master: " +
        spark.sparkContext.master)

      
      // STEP 1: CREATE CSV DATASET
      
      val csvPath = "data/sales.csv"

      createSalesDataset(csvPath)


      
      // STEP 2: LOAD CSV INTO SPARK DATAFRAME
      
      println("\n" + "=" * 75)
      println("STEP 2: LOADING CSV INTO SPARK DATAFRAME")
      println("=" * 75)

      val rawDF = spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .csv(csvPath)

      println("\nOriginal Dataset:")
      rawDF.show(50, truncate = false)

      println("\nTotal Records: " + rawDF.count())


      
      // STEP 3(a): DISPLAY SCHEMA
      
      println("\n" + "=" * 75)
      println("STEP 3(a): DATAFRAME SCHEMA")
      println("=" * 75)

      rawDF.printSchema()

      println("\nColumn Names:")
      rawDF.columns.foreach(println)


      
      // STEP 3(b): IDENTIFY MISSING AND INVALID VALUES
      

      println("\n" + "=" * 75)
      println("STEP 3(b): DATA CLEANING")
      println("=" * 75)

   

      val typedDF = rawDF
        .withColumn(
          "TransactionID",
          trim(col("TransactionID")).cast(IntegerType)
        )
        .withColumn(
          "ProductName",
          trim(col("ProductName"))
        )
        .withColumn(
          "Category",
          trim(col("Category"))
        )
        .withColumn(
          "StoreLocation",
          trim(col("StoreLocation"))
        )
        .withColumn(
          "QuantitySold",
          trim(col("QuantitySold")).cast(IntegerType)
        )
        .withColumn(
          "UnitPrice",
          trim(col("UnitPrice")).cast(DoubleType)
        )
        .withColumn(
          "TransactionDate",
          to_date(col("TransactionDate"), "yyyy-MM-dd")
        )

      println("\nDataset after type conversion:")
      typedDF.printSchema()

      // Identify missing or invalid records

      val invalidDF = typedDF.filter(

        col("TransactionID").isNull ||

        col("ProductName").isNull ||
        length(col("ProductName")) === 0 ||

        col("Category").isNull ||
        length(col("Category")) === 0 ||

        col("StoreLocation").isNull ||
        length(col("StoreLocation")) === 0 ||

        col("QuantitySold").isNull ||
        col("QuantitySold") <= 0 ||

        col("UnitPrice").isNull ||
        col("UnitPrice") <= 0 ||

        col("TransactionDate").isNull
      )

      println("\nMissing or Invalid Records:")
      invalidDF.show(truncate = false)

      println(
        "Number of invalid records: " + invalidDF.count()
      )

      // Remove invalid records

      val cleanDF = typedDF.filter(

        col("TransactionID").isNotNull &&

        col("ProductName").isNotNull &&
        length(col("ProductName")) > 0 &&

        col("Category").isNotNull &&
        length(col("Category")) > 0 &&

        col("StoreLocation").isNotNull &&
        length(col("StoreLocation")) > 0 &&

        col("QuantitySold").isNotNull &&
        col("QuantitySold") > 0 &&

        col("UnitPrice").isNotNull &&
        col("UnitPrice") > 0 &&

        col("TransactionDate").isNotNull
      )

      // Persist cleaned data because it is reused
      // in several subsequent operations.

      cleanDF.persist(StorageLevel.MEMORY_AND_DISK)

      println("\nCleaned Dataset:")
      cleanDF.show(truncate = false)

      println(
        "Valid transaction count: " + cleanDF.count()
      )


      
      // STEP 3(c): CALCULATE TOTAL SALES PER TRANSACTION
    

      println("\n" + "=" * 75)
      println("STEP 3(c): TOTAL SALES PER TRANSACTION")
      println("=" * 75)

      val salesDF = cleanDF.withColumn(
        "TotalSales",
        round(
          col("QuantitySold") * col("UnitPrice"),
          2
        )
      )

      println("\nTransaction-wise Sales:")
      salesDF.select(
        "TransactionID",
        "ProductName",
        "QuantitySold",
        "UnitPrice",
        "TotalSales"
      ).show(50, truncate = false)


      
      // STEP 3(d): TOTAL REVENUE BY PRODUCT CATEGORY
      
      println("\n" + "=" * 75)
      println("STEP 3(d): REVENUE BY PRODUCT CATEGORY")
      println("=" * 75)

      val categoryRevenueDF = salesDF
        .groupBy("Category")
        .agg(
          round(sum("TotalSales"), 2)
            .alias("TotalRevenue")
        )
        .orderBy(desc("TotalRevenue"))

      categoryRevenueDF.show(truncate = false)


      
      // STEP 3(e): TOP FIVE BEST-SELLING PRODUCTS
      

      println("\n" + "=" * 75)
      println("STEP 3(e): TOP FIVE BEST-SELLING PRODUCTS")
      println("=" * 75)

      // Best-selling means highest total quantity sold.

      val topProductsDF = salesDF
        .groupBy("ProductName", "Category")
        .agg(
          sum("QuantitySold")
            .alias("TotalQuantitySold"),

          round(sum("TotalSales"), 2)
            .alias("TotalRevenue")
        )
        .orderBy(
          desc("TotalQuantitySold"),
          desc("TotalRevenue")
        )
        .limit(5)

      topProductsDF.show(truncate = false)


      
      // STEP 3(f): LOCATION-WISE REVENUE
      

      println("\n" + "=" * 75)
      println("STEP 3(f): LOCATION-WISE REVENUE")
      println("=" * 75)

      val locationRevenueDF = salesDF
        .groupBy("StoreLocation")
        .agg(
          round(sum("TotalSales"), 2)
            .alias("TotalRevenue")
        )
        .orderBy(desc("TotalRevenue"))

      locationRevenueDF.show(truncate = false)


     
      // STEP 3(g): FILTER TRANSACTIONS ABOVE RS. 10,000
      
      println("\n" + "=" * 75)
      println("STEP 3(g): TRANSACTIONS EXCEEDING RS. 10,000")
      println("=" * 75)

      val highValueDF = salesDF
        .filter(col("TotalSales") > 10000)
        .orderBy(desc("TotalSales"))

      highValueDF.show(truncate = false)

      println(
        "High-value transaction count: " +
          highValueDF.count()
      )


     
      // TASK 4: GROUPING, AGGREGATION, SORTING AND FILTERING
    
      println("\n" + "=" * 75)
      println("TASK 4: GROUPING, AGGREGATION, SORTING AND FILTERING")
      println("=" * 75)

      // Grouping by category and location

      val categoryLocationDF = salesDF
        .groupBy("Category", "StoreLocation")
        .agg(
          sum("QuantitySold").alias("TotalQuantity"),

          round(sum("TotalSales"), 2)
            .alias("TotalRevenue")
        )
        .orderBy(
          asc("Category"),
          desc("TotalRevenue")
        )

      println("\nCategory-wise and Location-wise Analysis:")
      categoryLocationDF.show(truncate = false)

      // Filtering

      val electronicsDF = salesDF
        .filter(col("Category") === "Electronics")

      println("\nElectronics Transactions:")
      electronicsDF.show(truncate = false)

      // Sorting

      val sortedSalesDF = salesDF
        .orderBy(desc("TotalSales"))

      println("\nTransactions Sorted by Sales:")
      sortedSalesDF.show(truncate = false)


     
      // TASK 5: COMPARE RDDs AND DATAFRAMES
     
      println("\n" + "=" * 75)
      println("TASK 5: RDD AND DATAFRAME COMPARISON")
      println("=" * 75)

      // DataFrame aggregation

      println("\nCATEGORY REVENUE USING DATAFRAME API:")

      val dataframeResult = salesDF
        .groupBy("Category")
        .agg(
          round(sum("TotalSales"), 2)
            .alias("TotalRevenue")
        )
        .orderBy("Category")

      dataframeResult.show(truncate = false)

      // Equivalent aggregation using RDD API

      println("\nCATEGORY REVENUE USING RDD API:")

      val categoryRDD = salesDF
        .select("Category", "TotalSales")
        .rdd
        .map(row =>
          (
            row.getString(0),
            row.getDouble(1)
          )
        )

      val categoryRevenueRDD = categoryRDD
        .reduceByKey(_ + _)

      categoryRevenueRDD
        .collect()
        .sortBy(_._1)
        .foreach {
          case (category, revenue) =>
            println(
              f"$category%-20s Rs. $revenue%.2f"
            )
        }

      println("\nRDD Lineage:")
      println(categoryRevenueRDD.toDebugString)


     
      // TASK 6: SPARK UI AND EXECUTION PLAN / DAG
      
      println("\n" + "=" * 75)
      println("TASK 6: SPARK UI, EXECUTION PLAN AND DAG")
      println("=" * 75)

      println("\nDataFrame Physical and Logical Execution Plan:")

      dataframeResult.explain(true)

      println("\nSpark UI URL:")
      println("http://localhost:4040")

      println("\nSpark Application ID:")
      println(spark.sparkContext.applicationId)

      println("\nSpark Default Parallelism:")
      println(spark.sparkContext.defaultParallelism)

      println("\nRDD Partition Count:")
      println(salesDF.rdd.getNumPartitions)


      
      // TASK 7: LAZY EVALUATION AND SPARK OPTIMIZATION
     
      println("\n" + "=" * 75)
      println("TASK 7: LAZY EVALUATION AND OPTIMIZATION")
      println("=" * 75)

      // Define transformations

      val lazyDF = salesDF
        .filter(col("TotalSales") > 5000)
        .select(
          "TransactionID",
          "ProductName",
          "TotalSales"
        )

      println("\nTransformations have been defined.")

      println(
        "No action has yet been called on this new DataFrame."
      )

      println("\nExecution plan before action:")
      lazyDF.explain(true)

      // Action triggers execution

      println("\nCalling count() to trigger execution...")

      val lazyCount = lazyDF.count()

      println(
        "Number of transactions with sales above Rs. 5000: " +
          lazyCount
      )

      println("\nSpark optimized query plan:")
      lazyDF.explain(true)


      
      // FINAL SUMMARY
      
      println("\n")
      println("*" * 75)
      println("             FINAL SALES ANALYSIS SUMMARY")
      println("*" * 75)

      println(
        f"Original CSV Records       : ${rawDF.count()}%d"
      )

      println(
        f"Invalid Records            : ${invalidDF.count()}%d"
      )

      println(
        f"Valid Transactions         : ${cleanDF.count()}%d"
      )

      val totalRevenue = salesDF
        .agg(sum("TotalSales"))
        .first()
        .getDouble(0)

      println(
        f"Total Revenue              : Rs. $totalRevenue%.2f"
      )

      println(
        f"High Value Transactions    : ${highValueDF.count()}%d"
      )

      println(
        f"Number of Categories       : ${categoryRevenueDF.count()}%d"
      )

      println(
        f"Number of Store Locations  : ${locationRevenueDF.count()}%d"
      )

      println(
        f"RDD Partitions             : ${salesDF.rdd.getNumPartitions}%d"
      )

      println("*" * 75)
      println("       SALES DATA ANALYSIS COMPLETED SUCCESSFULLY")
      println("*" * 75)


      
      // KEEP SPARK UI ALIVE FOR INSPECTION
    

      println("\nSpark Web UI is available at:")
      println("http://localhost:4040")

      println("\nKeep the application running for 2 minutes.")
      println("Inspect Jobs, Stages, SQL and DAG in Spark UI.")

      Thread.sleep(300000L)

      // Release cached DataFrame

      cleanDF.unpersist()

    } finally {

      spark.stop()

      println("\nSpark Session Stopped.")
    }
  }
}
