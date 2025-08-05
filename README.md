# Spark GraphX Social Network Analysis

Explore graph analytics using Apache Spark’s GraphX on a sample social network.

## Features

- Loads user and relationship data from CSV files.
- Computes PageRank to rank influential users.
- Detects communities with Connected Components.
- Outputs results for further visualization.

## How to Run

1. **Prepare Data:**
   - `vertices.csv` (e.g., id,name)
   - `edges.csv` (e.g., src,dst)

2. **Build and Run:**
   - Ensure Spark is installed.
   - Submit the job:
     ```bash
     spark-submit --class SocialNetworkGraphX --master local[*] graphx_social_network.scala
     ```

3. **Output:**
   - Console: Top users and communities.
   - Files: `pagerank_results.csv`, `edges_for_viz.csv`, `vertices_for_viz.csv`

## Customization

- Replace the CSV files with your own network data.
- Try different GraphX algorithms (e.g., Label Propagation).
- Load outputs into Gephi for visualization.

## Learning Outcomes

- Understand GraphX graph processing.
- Apply PageRank and community detection.
- Prepare graph data for further analysis and visualization.