# BD12 – Team 12
## Temperature-Predicting Replication–Erasure Coding Conversion Policy for Distributed Storage Systems

### 1. Project Overview

Distributed storage systems store large amounts of data and must balance storage efficiency, access performance, reliability, and network overhead.

Replication and Erasure Coding (EC) are two commonly used storage techniques.

- **Replication:** Stores multiple copies of data to provide faster access and availability.
- **Erasure Coding:** Stores data in data and parity fragments to reduce storage overhead while maintaining fault tolerance.

This project proposes a temperature-prediction-based storage management approach that dynamically selects between replication and erasure coding according to predicted file access behaviour.

The objective is to reduce overall storage and system costs while maintaining data reliability and access performance.

### 2. Problem Statement

Traditional distributed storage systems often use fixed storage policies or predefined rules to determine how data is stored.

However, file access patterns change over time. Frequently accessed files require faster access, whereas rarely accessed files can use more storage-efficient techniques.

This project aims to develop a predictive and cost-aware policy that identifies changing file temperatures and dynamically determines whether replication or erasure coding is more suitable.

### 3. Objectives

1. Analyze historical storage I/O traces and file access patterns.
2. Predict future file temperature using machine learning.
3. Classify files into hot, warm, and cold categories.
4. Develop a cost-aware decision policy for replication and erasure coding.
5. Implement dynamic conversion between replication and erasure coding.
6. Integrate the proposed approach with Hadoop Distributed File System (HDFS).
7. Evaluate the proposed approach against a baseline storage configuration.

### 4. Proposed Methodology

The proposed system consists of the following stages:

1. Dataset collection and exploration.
2. Data preprocessing and cleaning.
3. Feature extraction and engineering.
4. Future file-temperature prediction using machine learning.
5. Cost-aware storage policy selection.
6. Replication and erasure coding conversion.
7. Hadoop integration.
8. Experimental evaluation and performance comparison.

### 5. Dataset

**Dataset:** Google Thesios I/O Traces

**Official dataset repository:**  
https://github.com/google-research-datasets/thesios

**Storage location:**  
Google Cloud Storage – `gs://thesios-io-traces/`

**Selected dataset configuration:**
- Cluster: `cluster1_16TB`
- Date range: January 15–28, 2024
- Selected shard: `data-00000-of-00100`
- Number of daily shard samples: 14

The selected traces contain I/O request information such as:
- Filename
- Application
- I/O operation type
- I/O zone
- Redundancy type
- Request and response sizes
- Start time
- Simulated latency

**Sampling limitation:** One shard out of 100 is selected for each day. Therefore, the collected dataset represents 14 daily shard samples rather than the complete daily traces.

Raw dataset files are maintained locally and are not uploaded to this GitHub repository.

### 6. Technologies Used

The planned technologies include:

- Ubuntu 22.04
- Python
- Pandas and NumPy
- Scikit-learn
- XGBoost
- Jupyter Notebook
- Apache Hadoop
- Hadoop Distributed File System (HDFS)
- Git and GitHub

### 7. Machine Learning Models

The planned models for comparison are:

- Decision Tree
- Random Forest
- XGBoost

Model evaluation will include accuracy, precision, recall, F1-score, and confusion matrix.

### 8. Project Repository Structure

```text
BD12/
├── dashboard/
├── dataset/
│   ├── processed/
│   └── raw/
├── models/
├── notebooks/
├── results/
│   └── graphs/
├── src/
├── README.md
├── requirements.txt
└── .gitignore
```

### 9. Evaluation Metrics

The proposed approach will be evaluated using:

- Storage consumption
- Read and write latency
- Storage conversion overhead
- Repair cost
- Network overhead
- Reliability
- Machine learning prediction performance

The proposed approach will be compared with a baseline replication-based storage configuration.

### 10. Current Project Status

- [x] Development environment setup
- [x] Project folder structure creation
- [x] Dataset selection
- [x] Collection of 14 daily shard samples
- [x] Initial dataset verification
- [x] GitHub repository creation
- [ ] Dataset preprocessing
- [ ] Exploratory data analysis
- [ ] Feature engineering
- [ ] Temperature prediction
- [ ] Cost-aware policy implementation
- [ ] Replication and erasure coding implementation
- [ ] Hadoop integration
- [ ] Experimental evaluation
- [ ] Final results and documentation

### 11. Team Information

**Team Number:** 12

**Project:** Big Data Case Study

**Repository:** BD12 – Temperature-Predicting Replication–Erasure Coding Conversion Policy
