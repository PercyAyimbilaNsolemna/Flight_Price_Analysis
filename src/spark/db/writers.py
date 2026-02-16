def write_df_to_postgres(df, table, jdbc_url, properties, mode="overwrite"):
    df.write \
      .format("jdbc") \
      .option("url", jdbc_url) \
      .option("dbtable", table) \
      .option("truncate", "true") \
      .options(**properties) \
      .mode(mode) \
      .save()
