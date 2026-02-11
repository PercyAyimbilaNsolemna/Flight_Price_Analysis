def write_df_to_postgres(df, table, jdbc_url, properties, mode="append"):
    df.write \
      .format("jdbc") \
      .option("url", jdbc_url) \
      .option("dbtable", table) \
      .options(**properties) \
      .mode(mode) \
      .save()
