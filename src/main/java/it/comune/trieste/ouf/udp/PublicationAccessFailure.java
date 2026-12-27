package it.comune.trieste.ouf.udp;

import java.time.*;
import java.time.format.DateTimeFormatter;

/** Safe classification of read-only owner transport failures, without response bodies or credentials. */
final class PublicationAccessFailure extends IllegalStateException {
  private static final Instant POSTGRES_END=Instant.parse("+294277-01-01T00:00:00Z");
  private final boolean retryable;
  private final int httpStatus;
  private final Instant retryNotBefore;
  final CodelistRetry.Cause failedRead;
  Instant serverFloor;
  private PublicationAccessFailure(String code,boolean retryable,Instant retryNotBefore){
    this(code,retryable,retryNotBefore,null);
  }
  private PublicationAccessFailure(String code,boolean retryable,Instant retryNotBefore,CodelistRetry.Cause read){
    this(code,retryable,retryNotBefore,read,0);
  }
  private PublicationAccessFailure(String code,boolean retryable,Instant retryNotBefore,CodelistRetry.Cause read,int status){
    super(code);this.retryable=retryable;this.retryNotBefore=retryNotBefore;this.failedRead=read;this.httpStatus=status;
  }
  PublicationAccessFailure at(CodelistRetry.Cause read){
    if(failedRead!=null)return this;
    var tagged=new PublicationAccessFailure(getMessage(),retryable,retryNotBefore,read,httpStatus);
    tagged.serverFloor=serverFloor;
    return tagged;
  }
  boolean retryable(){return retryable;}
  Instant retryNotBefore(){return retryNotBefore;}
  static PublicationAccessFailure network(){return new PublicationAccessFailure("UDP_PUBLICATION_UNAVAILABLE",true,null);}
  static PublicationAccessFailure invalid(){return new PublicationAccessFailure("UDP_PUBLICATION_RESPONSE_INVALID",false,null);}
  static PublicationAccessFailure clock(){return new PublicationAccessFailure("UDP_PUBLICATION_CLOCK_SKEW",true,null);}
  static PublicationAccessFailure credential(){return new PublicationAccessFailure("UDP_PUBLICATION_CREDENTIAL_UNAVAILABLE",false,null);}
  static PublicationAccessFailure credentialUnavailable(CodelistRetry.Cause read){
    return new PublicationAccessFailure("UDP_PUBLICATION_CREDENTIAL_UNAVAILABLE",true,null,read);
  }
  static PublicationAccessFailure codelist(int status,String after,Instant now){
    if(status==202 || status==408 || status==429 || status>=500 && status<600){
      // Only positive delta seconds, representable in the durable PostgreSQL due timestamp.
      if(after==null || !after.matches("[1-9][0-9]{0,12}"))return deferred(null);
      var due=now.plusSeconds(Long.parseLong(after));
      return deferred(due.isBefore(POSTGRES_END)?due:null);
    }
    return status(status,after,now);
  }
  private static boolean closesVersion(int status){
    return status==400 || status==409 || status==410 || status==422;
  }
  boolean closesVersion(){return closesVersion(httpStatus);}
  static PublicationAccessFailure codelistV2(int status,String after,Instant now){
    if(closesVersion(status))
      return new PublicationAccessFailure("UDP_CODELIST_HTTP_"+status,false,null,null,status);
    try{
      var due=retryAfter(after,now);
      return deferred(due!=null && due.isBefore(POSTGRES_END)?due:null);
    }catch(PublicationAccessFailure malformed){return deferred(null);}
  }
  static PublicationAccessFailure status(int status,String retryAfter,Instant now){
    return status(status,retryAfter,now,null);
  }
  static PublicationAccessFailure deferred(Instant due){
    return new PublicationAccessFailure("UDP_PUBLICATION_UNAVAILABLE",true,due);
  }
  static PublicationAccessFailure status(int status,String retryAfter,Instant now,Instant quota){
    if(status==408 || status==425 || status==429 || status/100==5)
      return deferred(GatewayReadPacing.later(readable(retryAfter,now),quota));
    return new PublicationAccessFailure(status==401||status==403?"UDP_PUBLICATION_ACCESS_DENIED":
      status==404||status==410?"UDP_PUBLICATION_REFERENCE_NOT_FOUND":"UDP_PUBLICATION_HTTP_PERMANENT",false,null,null,status);
  }
  // A temporary answer stays temporary when it does not say clearly for how long: whoever waits has its own interval.
  static Instant readable(String retryAfter,Instant now){
    try{
      var due=retryAfter(retryAfter,now);
      return due!=null && due.isBefore(POSTGRES_END)?due:null;
    }
    catch(PublicationAccessFailure malformed){return null;}
  }
  static Instant retryAfter(String value,Instant now){
    if(value==null||value.isBlank())return null;
    String text=value.strip();
    try{
      if(text.matches("[0-9]{1,18}"))return now.plusSeconds(Long.parseLong(text));
      return ZonedDateTime.parse(text,DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
    }catch(RuntimeException malformed){
      // An uninterpretable server admission delay must not become an immediate retry.
      throw new PublicationAccessFailure("UDP_PUBLICATION_RETRY_AFTER_INVALID",false,null);
    }
  }
}
