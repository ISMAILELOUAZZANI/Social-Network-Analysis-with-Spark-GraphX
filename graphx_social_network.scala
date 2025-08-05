import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

object SocialNetworkGraphX {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("GraphX Social Network Analysis")
      .master("local[*]")
      .getOrCreate()
    val sc = spark.sparkContext

    // Load vertices: id, name
    val vertexFile = "vertices.csv"
    val vertices: RDD[(VertexId, String)] = sc.textFile(vertexFile)
      .filter(!_.startsWith("id"))
      .map { line =>
        val Array(id, name) = line.split(",")
        (id.toLong, name)
      }

    // Load edges: src, dst
    val edgeFile = "edges.csv"
    val edges: RDD[Edge[Int]] = sc.textFile(edgeFile)
      .filter(!_.startsWith("src"))
      .map { line =>
        val Array(src, dst) = line.split(",")
        Edge(src.toLong, dst.toLong, 1)
      }

    // Build the Graph
    val graph = Graph(vertices, edges)

    // 1. PageRank: Find influential users
    val ranks = graph.pageRank(0.0001).vertices
    val ranksByName = ranks.join(vertices).map {
      case (id, (rank, name)) => (name, rank)
    }
    println("Top Influential Users (PageRank):")
    ranksByName.sortBy(-_._2).take(10).foreach { case (name, rank) =>
      println(f"$name%s\t$rank%.4f")
    }

    // 2. Connected Components: Community detection
    val cc = graph.connectedComponents().vertices
    val ccByName = cc.join(vertices).map {
      case (id, (component, name)) => (component, name)
    }.groupByKey()
    println("\nCommunities (Connected Components):")
    ccByName.collect().foreach { case (component, members) =>
      println(s"Community $component: ${members.mkString(", ")}")
    }

    // 3. Save results for visualization
    ranksByName.map { case (name, rank) => s"$name,$rank" }
      .saveAsTextFile("pagerank_results.csv")
    edges.map(e => s"${e.srcId},${e.dstId}")
      .saveAsTextFile("edges_for_viz.csv")
    vertices.map { case (id, name) => s"$id,$name" }
      .saveAsTextFile("vertices_for_viz.csv")

    spark.stop()
  }
}