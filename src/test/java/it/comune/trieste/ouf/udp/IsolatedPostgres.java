package it.comune.trieste.ouf.udp;

import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** No leftover work or background scheduler in the measured database. */
final class IsolatedPostgres implements AutoCloseable {
  private final JdbcClient admin;
  private final String name="udp_test_"+UUID.randomUUID().toString().replace("-","");
  final DriverManagerDataSource source;
  private final Flyway template;

  IsolatedPostgres(JdbcClient admin,Flyway template){
    this.admin=admin;
    this.template=template;
    String url=System.getenv("OUF_UDP_DB_URL");
    int query=url.indexOf('?');
    String base=query<0?url:url.substring(0,query);
    source=new DriverManagerDataSource(base.substring(0,base.lastIndexOf('/')+1)+name+url.substring(base.length()),
        System.getenv("OUF_UDP_DB_USER"),System.getenv("OUF_UDP_DB_PASSWORD"));
    admin.sql("create database "+name).update();
  }

  void migrate(boolean lots){
    var migration=Flyway.configure().configuration(template.getConfiguration()).dataSource(source);
    if(!lots)migration.locations("classpath:db/migration");
    migration.load().migrate();
  }

  @Override public void close(){
    admin.sql("drop database "+name+" with (force)").update();
  }
}
