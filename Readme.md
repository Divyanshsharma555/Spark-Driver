# Week-6 Spark Assignment

## 📌 Objective

The objective of this assignment is to understand the fundamentals of Apache Spark, including Spark Architecture, Lazy Evaluation, DataFrame transformations, schema handling, filtering, optimized file formats, and building efficient data processing pipelines using PySpark.

---

## 🛠️ Technologies Used

* Python 3.x
* Apache Spark (PySpark)
* VS Code
* Java JDK
* Git & GitHub

---

## 📂 Project Structure

```
SPARK/
│
├── Data/
│   └── Sample - Superstore.csv
│
├── Output/
│   ├── parquet_data/
│   └── final_csv/
│
├── Screenshots/
│
├── Spark_Que.py
├── requirements.txt
└── README.md
```

---

## 📊 Dataset

**Dataset Used:** Sample - Superstore.csv

The dataset contains sales records including:

* Order ID
* Customer ID
* Customer Name
* Product Name
* Category
* Sub-Category
* Sales
* Quantity
* Discount
* Profit
* Region
* Ship Mode

---

## 🚀 Installation

### 1. Clone the Repository

```bash
git clone https://github.com/YourUsername/Week-6-Spark-Assignment.git
```

### 2. Navigate to the Project

```bash
cd Week-6-Spark-Assignment
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

---

## ▶️ Run the Project

Execute the Python file:

```bash
python Spark_Que.py
```

---

## 📚 Assignment Questions Covered

### Q1

Spark Architecture (Driver, Cluster Manager, Executors)

### Q2

Lazy Evaluation

### Q3

Reading CSV files

### Q4

CSV vs Parquet

### Q5

Filtering and Selecting Columns

### Q6

Rename Columns and Cast Data Types

### Q7

DAG (Lineage Graph) & Fault Tolerance

### Q8

Filtering with Multiple Conditions

### Q9

Predicate Pushdown

### Q10

Creating New Columns

### Q11

Transformations vs Actions

### Q12

Read Parquet → Filter → Save CSV

### Q13

Client Mode vs Cluster Mode

### Q14

Filtering using OR Condition

### Q15

Why `show()` is preferred over `collect()`

---

## 🔄 Data Processing Pipeline

```
Read CSV
     │
     ▼
Infer Schema
     │
     ▼
Select Required Columns
     │
     ▼
Filter Records
     │
     ▼
Rename Columns
     │
     ▼
Cast Data Types
     │
     ▼
Create New Columns
     │
     ▼
Save as Parquet
     │
     ▼
Read Parquet
     │
     ▼
Filter NULL Values
     │
     ▼
Save Final Output as CSV
```

---

## ⚡ Spark Concepts Demonstrated

* Spark Architecture
* Driver Program
* Executors
* Cluster Manager
* Lazy Evaluation
* Directed Acyclic Graph (DAG)
* Transformations
* Actions
* Predicate Pushdown
* Schema Inference
* DataFrame Operations
* CSV Processing
* Parquet Processing
* Filtering
* Column Selection
* Data Type Casting
* Fault Tolerance

---

## 📈 Performance Insights

* Spark uses **Lazy Evaluation** to optimize execution plans.
* **Parquet** is faster than CSV because it stores data in a columnar format and supports compression.
* **Predicate Pushdown** reduces disk I/O by reading only the required data.
* Using **show()** is safer than **collect()** for large datasets because it avoids loading the complete dataset into the Driver memory.
* Spark provides fault tolerance using **DAG (Lineage Graph)**, allowing lost partitions to be recomputed automatically.

---

## 📷 Execution Results

Execution screenshots are available in the **Screenshots/** folder.

---

## 👨‍💻 Author

**Divyansh Sharma**

B.Tech Computer Science Engineering

Poornima Institute of Engineering & Technology, Jaipur

GitHub: https://github.com/Divyanshsharma555

LinkedIn: https://www.linkedin.com/in/divyansh-sharma-835263291/
