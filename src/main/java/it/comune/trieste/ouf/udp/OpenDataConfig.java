package it.comune.trieste.ouf.udp;

import java.math.BigDecimal;
import java.net.URI;
import java.util.*;
import org.springframework.boot.context.properties.*;
import org.springframework.context.annotation.Configuration;

@ConfigurationProperties("ouf.udp.open-data")
record OpenDataConfig(boolean enabled, boolean objectUrlEnabled, String publicBaseUrl, String organization, String ipa,
    Map<String,Office> offices, String title, String description, String language,
    License license, BigDecimal holdShare, boolean catalogTerritorial, String fileStem,
    Map<String,String> themes, Map<String,String> frequencies, Map<String,String> hvdCategories,
    National national,String tenant,java.time.Duration minInterval,int draftHours,int maxDownloads,int maxWorkers) {
  @Configuration(proxyBeanMethods=false)
  @EnableConfigurationProperties(OpenDataConfig.class)
  static class Registration {}

  record Office(String name, String email) {}
  record License(String uri, String name, String type, String typeLabel) {}
  record National(String taxCode, String plate, String phone, Map<String,Integer> ibanLengths) {}

  static final String EU="http://publications.europa.eu/resource/authority/";
  static final String HVD="http://data.europa.eu/bna/";
  static final String LICENCES="https://w3id.org/italia/controlled-vocabulary/licences/";

  OpenDataConfig {
    if(objectUrlEnabled && (!enabled || !https(publicBaseUrl) || !"/opendata".equals(URI.create(publicBaseUrl).getRawPath())
        || publicBaseUrl.length()+126>2048))throw new IllegalArgumentException("UDP_OPEN_DATA_OBJECT_CONFIGURATION");
    if(publicBaseUrl!=null)publicBaseUrl=publicBaseUrl.replaceFirst("/+$","");
    offices=copy(offices);
    themes=copy(themes);
    frequencies=copy(frequencies);
    hvdCategories=copy(hvdCategories);
    if(enabled){
      String problem=problem(publicBaseUrl,organization,ipa,offices,title,description,language,license,
          holdShare,fileStem,national);
      if(problem!=null){
        org.slf4j.LoggerFactory.getLogger(OpenDataConfig.class).warn("UDP_OPEN_DATA_DISABLED field={}",problem);
        enabled=false;
        if(objectUrlEnabled)throw new IllegalArgumentException("UDP_OPEN_DATA_OBJECT_CONFIGURATION");
      }
    }
  }

  private static <T> Map<String,T> copy(Map<String,T> map){
    return map==null?Map.of():Map.copyOf(map);
  }

  private static boolean https(String s){
    try{
      var u=URI.create(s);
      return "https".equals(u.getScheme()) && u.getHost()!=null && u.getUserInfo()==null
          && u.getQuery()==null && u.getFragment()==null && u.normalize().equals(u);
    }catch(IllegalArgumentException | NullPointerException e){return false;}
  }

  static boolean plain(String s){
    return s!=null && !s.isBlank() && s.codePoints().allMatch(c->c==9 || c==10 || c==13 ||
        c>=32 && c<=0xd7ff || c>=0xe000 && c<=0xfffd || c>=0x10000);
  }

  private static String problem(String base,String org,String ipa,Map<String,Office> offices,String title,
      String description,String language,License license,BigDecimal share,String stem,National national){
    if(!https(base))return "public-base-url";
    if(!plain(org))return "organization";
    if(!plain(ipa))return "ipa";
    if(offices.isEmpty())return "offices";
    for(var e:offices.entrySet()){
      if(!e.getKey().matches("[A-Za-z0-9_-][A-Za-z0-9_.-]*") || !plain(e.getValue().name()))return "offices.name";
      String email=e.getValue().email();
      if(email==null || !email.matches("[A-Za-z0-9._+-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+"))return "offices.email";
    }
    if(!plain(title))return "title";
    if(!plain(description))return "description";
    if(language==null || !language.matches(EU.replace(".","\\.")+"language/[A-Z]{3}"))return "language";
    if(license==null || !https(license.uri()) || !plain(license.name()) || !plain(license.typeLabel())
        || !https(license.type()) || !license.type().startsWith(LICENCES))return "license";
    if(share==null || share.signum()<0 || share.compareTo(BigDecimal.ONE)>0)return "hold-share";
    if(stem==null || !stem.matches("[a-z0-9_-]+"))return "file-stem";
    try{new OpenDataSignals(national);}
    catch(IllegalArgumentException | NullPointerException e){return "national";}
    return null;
  }

  String label(String iri){
    for(var vocab:List.of(Map.entry(EU+"data-theme/",themes),Map.entry(EU+"frequency/",frequencies),
        Map.entry(HVD,hvdCategories))){
      if(iri.startsWith(vocab.getKey())){
        String code=iri.substring(vocab.getKey().length());
        String label=vocab.getValue().get(code);
        if(plain(label) && code.matches("[A-Za-z0-9_-]+"))return label;
      }
    }
    throw new IllegalArgumentException("UNKNOWN_VOCABULARY_ENTRY");
  }

  void requireEnabled(){
    if(!enabled)throw new IllegalStateException("UDP_OPEN_DATA_DISABLED");
  }
}
