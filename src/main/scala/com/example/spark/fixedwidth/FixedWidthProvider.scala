package com.example.spark.fixedwidth

import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types._

final class FixedWidthProvider
    extends RelationProvider
    with SchemaRelationProvider
    with DataSourceRegister {

  override def shortName(): String = "fixedwidth"

  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String]
  ): BaseRelation = {
    val dataSchema = FixedWidthSchema.fromOptions(parameters)
    createRelation(sqlContext, parameters, dataSchema)
  }

  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      schema: StructType
  ): BaseRelation = {

    val options = FixedWidthOptions(parameters, schema)

    val outputSchema =
      if (options.output == "METADATA") options.metadataSchema
      else schema

    new FixedWidthRelation(
      sqlContext,
      options,
      schema,
      outputSchema
    )
  }
}
