package com.example.spark.fixedwidth

import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types.StructType

final class FixedWidthProvider
    extends RelationProvider
    with SchemaRelationProvider
    with DataSourceRegister {

  override def shortName(): String = "fixedwidth"

  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String]
  ): BaseRelation = {
    val schema = FixedWidthSchema.fromOptions(parameters)
    createRelation(sqlContext, parameters, schema)
  }

  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      schema: StructType
  ): BaseRelation = {
    val options = FixedWidthOptions(parameters, schema)
    new FixedWidthRelation(sqlContext, options, schema)
  }
}
