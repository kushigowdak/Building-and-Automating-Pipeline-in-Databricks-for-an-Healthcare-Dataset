# 🏥 Healthcare Data Pipeline (Medallion Architecture)

---

## 🎯 **Objective**

To design and implement a **data pipeline on Databricks** using a healthcare dataset, following the **Medallion Architecture** (Bronze → Silver → Gold).
The pipeline performs **data ingestion, cleaning, transformation, aggregation**, and **automation** with dashboards and notifications.

---

## ✅ **Outcomes**

1. A fully functional **end-to-end pipeline** on Databricks.
2. Cleaned and aggregated data stored in **Bronze**, **Silver**, and **Gold** tables.
3. Automated **revenue dashboards** for insights.
4. Scheduled **job execution** with **email notifications** for monitoring.

---

## 🧰 **Tools & Technologies**

* **Databricks Community/Enterprise Edition**
* **Apache Spark (PySpark API)**
* **Databricks SQL & Notebooks**
* **Databricks Jobs (for scheduling & alerts)**
* **Dataset:** `healthcare_orders.csv`

---

## 🧪 **Lab Procedure**

---

### **Step 1: Ingestion & Cleaning (Bronze → Silver)**

1. **Upload Dataset**

   * Upload `healthcare_orders.csv` into the **Databricks File System (DBFS)** using the Databricks UI or `%fs cp` command.

2. **Create Bronze Table (Raw Data)**

   ```python
   from pyspark.sql import SparkSession

   spark = SparkSession.builder.appName("HealthcarePipeline").getOrCreate()

   bronze_df = spark.read.csv("/FileStore/healthcare_orders.csv", header=True, inferSchema=True)
   bronze_df.write.format("delta").mode("overwrite").saveAsTable("bronze_healthcare_orders")
   ```

3. **Clean Data (PySpark Transformations)**

   ```python
   from pyspark.sql.functions import col, to_date, expr

   silver_df = bronze_df.withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd")) \
                        .withColumn("total_value", expr("quantity * price"))

   silver_df.write.format("delta").mode("overwrite").saveAsTable("silver_healthcare_orders")
   ```

---

### **Step 2: Aggregation & Enrichment (Silver → Gold)**

1. **Load Silver Table**

   ```python
   silver_df = spark.read.table("silver_healthcare_orders")
   ```

2. **Aggregate Revenue by Service Category**

   ```python
   service_sales = silver_df.groupBy("service_category") \
                            .agg({"total_value": "sum"}) \
                            .withColumnRenamed("sum(total_value)", "total_revenue")

   service_sales.write.format("delta").mode("overwrite").saveAsTable("gold_healthcare_service_sales")
   ```

3. **Calculate Daily Revenue Trends**

   ```python
   daily_sales = silver_df.groupBy("order_date") \
                          .agg({"total_value": "sum"}) \
                          .withColumnRenamed("sum(total_value)", "daily_revenue")

   daily_sales.write.format("delta").mode("overwrite").saveAsTable("gold_healthcare_daily_sales")
   ```

---

### **Step 3: Dashboard & Visualization**

Use **Databricks SQL Dashboard** or **Notebook Visualizations**:

**Visuals to Include:**

* 📊 **Bar Chart:** Revenue by Service Category (`gold_healthcare_service_sales`)
* 📈 **Line Chart:** Daily Revenue Trends (`gold_healthcare_daily_sales`)
* 🎛️ **Filters:** Add **City** and **Payment Method** filters for drill-down analysis

---

### **Step 4: Automation & Scheduling**

1. Convert the Notebook into a **Databricks Job**.
2. Set a **daily or weekly schedule** for automatic pipeline runs.
3. Ensure the workflow refreshes:

   * Bronze → Silver → Gold tables
   * Dashboards post-run

---

### **Step 5: Email Notifications & Alerts**

1. In the **Job Settings → Notifications** section:

   * **On Success:** Send to *administrators*
   * **On Failure:** Send to *data engineering team*

Example configuration:

```
✅ Success → admin@company.com  
❌ Failure → data_engineers@company.com
```

---

## 🗂️ **Medallion Architecture Overview**

| Layer      | Table Name                                                     | Description                    |
| ---------- | -------------------------------------------------------------- | ------------------------------ |
| **Bronze** | `bronze_healthcare_orders`                                     | Raw ingested data from CSV     |
| **Silver** | `silver_healthcare_orders`                                     | Cleaned and transformed data   |
| **Gold**   | `gold_healthcare_service_sales`, `gold_healthcare_daily_sales` | Aggregated data for dashboards |

---

## 📊 **Example Insights**

* **Top Revenue-Generating Services**
* **Daily/Weekly Revenue Trends**
* **Revenue Distribution by City or Payment Method**

---

## ⚙️ **Execution Flow**

```
Bronze (Raw CSV)
     ↓
Silver (Cleaned + Transformed)
     ↓
Gold (Aggregated for Analytics)
     ↓
Dashboard + Alerts + Automated Jobs
```

---

## 📅 **Schedule Example**

| Task              | Frequency | Trigger        | Output          |
| ----------------- | --------- | -------------- | --------------- |
| Data Ingestion    | Daily     | Databricks Job | Bronze Table    |
| Data Cleaning     | Daily     | Job Workflow   | Silver Table    |
| Aggregation       | Daily     | Workflow Step  | Gold Tables     |
| Dashboard Refresh | Daily     | Post Job       | Updated Visuals |
| Notification      | Per Run   | Job Completion | Email Alert     |

---

## 📨 **Email Notification Template**

**Subject:** ✅ Databricks Pipeline Run Successful
**Body:**

```
Pipeline: Healthcare Orders  
Execution Date: {{date}}  
Status: SUCCESS ✅  
Updated Tables: Bronze, Silver, Gold  
Dashboard: Revenue Trends & Service Sales  
```

**Subject (on failure):** ❌ Databricks Pipeline Failed
**Body:**

```
Pipeline: Healthcare Orders  
Execution Date: {{date}}  
Status: FAILED ❌  
Error Log: {{link_to_job_logs}}
```

---

## 🏁 **Conclusion**

This project demonstrates an **end-to-end data engineering pipeline** using **Databricks and Apache Spark**, implementing the **Medallion Architecture** for scalable and reliable data processing in the **healthcare domain**.

