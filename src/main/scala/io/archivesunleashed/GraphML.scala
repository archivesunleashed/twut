/*
 * Copyright © 2019 The Archives Unleashed Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.archivesunleashed

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import org.apache.spark.sql.DataFrame

/** Writes an interaction graph as GraphML, for Gephi and other network
  * analysis tools.
  */
object GraphML {

  /** Writes a graph to a GraphML file on the driver's local filesystem,
    * replacing any existing file.
    *
    * The graph is collected to the driver, so aggregate it first (as
    * [[Twut.interactionGraph]] does).
    *
    * @param edges a DataFrame with "source", "target", "interaction_type",
    *   and "weight" columns, such as the result of interactionGraph.
    * @param path the file to write.
    */
  def write(edges: DataFrame, path: String): Unit = {
    val rows = edges
      .select("source", "target", "interaction_type", "weight")
      .collect()
      .map(r =>
        (
          r.getString(0),
          r.getString(1),
          r.getString(2),
          r.getAs[Number](3).longValue
        )
      )
    val nodes = rows.flatMap(r => Seq(r._1, r._2)).distinct.sorted
    val nodeIds = nodes.zipWithIndex.map { case (n, i) => n -> s"n$i" }.toMap

    val xml = new StringBuilder
    xml ++= "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
    xml ++= "<graphml xmlns=\"http://graphml.graphdrawing.org/xmlns\">\n"
    xml ++= "  <key id=\"label\" for=\"node\" attr.name=\"label\" attr.type=\"string\"/>\n"
    xml ++= "  <key id=\"interaction_type\" for=\"edge\" attr.name=\"interaction_type\" attr.type=\"string\"/>\n"
    xml ++= "  <key id=\"weight\" for=\"edge\" attr.name=\"weight\" attr.type=\"long\"/>\n"
    xml ++= "  <graph id=\"interactions\" edgedefault=\"directed\">\n"
    nodes.foreach { n =>
      val (id, label) = (nodeIds(n), escape(n))
      xml ++= s"""    <node id="$id"><data key="label">$label</data></node>\n"""
    }
    rows.zipWithIndex.foreach { case ((source, target, kind, weight), i) =>
      val (from, to) = (nodeIds(source), nodeIds(target))
      xml ++= s"""    <edge id="e$i" source="$from" target="$to">"""
      xml ++= s"""<data key="interaction_type">${escape(kind)}</data>"""
      xml ++= s"""<data key="weight">$weight</data></edge>\n"""
    }
    xml ++= "  </graph>\n</graphml>\n"

    Files.write(Paths.get(path), xml.toString.getBytes(StandardCharsets.UTF_8))
  }

  private def escape(s: String): String =
    s.replace("&", "&amp;")
      .replace("<", "&lt;")
      .replace(">", "&gt;")
      .replace("\"", "&quot;")
      .replace("'", "&apos;")
}
