package it.comune.trieste.ouf.udp;

import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Plans for statements over the rows of a whole lot, inside a transaction of the caller.
 * The statistics describe the tables as they were before the lot, often empty, and a pooled connection keeps the plan
 * of a repeated statement: both lead to a whole table read again for each row.
 */
final class LotSets {
  private LotSets(){}

  /** One pass over each set, at any size. Each statement names the lots and the versions it reads. */
  static void join(JdbcClient db,Runnable work){with(db,"enable_nestloop",work);}

  /** Few rows of a long history: each one is found by its own key. */
  static void look(JdbcClient db,Runnable work){with(db,"enable_seqscan",work);}

  private static void with(JdbcClient db,String avoided,Runnable work){
    String plans=set(db,"plan_cache_mode","force_custom_plan"),before=set(db,avoided,"off"),jit=set(db,"jit","off");
    work.run();
    // After a failure the transaction ends, and the settings with it.
    set(db,"jit",jit);
    set(db,avoided,before);
    set(db,"plan_cache_mode",plans);
  }
  private static String set(JdbcClient db,String name,String value){
    return db.sql("""
        with before as materialized (select current_setting(:name) as value)
        select value from before where set_config(:name,:value,true) is not null
        """).param("name",name).param("value",value).query(String.class).single();
  }
}
