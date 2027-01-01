package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotReferences.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.util.*;

/**
 * Internal comparison data of an installed plan. Both tuples use the same
 * component order after removing the optional separate category field.
 * The first component may carry a category prefix. Trailing checks qualify
 * candidates, so a contradiction remains distinguishable from an absent key.
 */
record LotReferenceProfile(String scope,List<Mode> modes,Map<String,String> categories,
                           int sourceCategory,int targetCategory,int checks,boolean confirmed,List<Map<String,String>> aliases){
  static LotReferenceProfile parse(String scope,JsonNode spec,Rule rule,Key key){
    check(spec.isObject());
    var allowed=Set.of("modi","categorie","categoriaDa","categoriaA","verifiche","precisioneConfermata","referenceProfile");
    spec.fieldNames().forEachRemaining(name->check(allowed.contains(name)));
    var modes=new ArrayList<Mode>();
    check(spec.path("modi").isArray());
    for(var mode:spec.get("modi")){
      check(mode.isTextual());
      modes.add(Mode.parse(mode.textValue()));
    }
    int checks=0;
    if(spec.has("verifiche")){
      var n=spec.get("verifiche");
      check(n.isIntegralNumber() && n.canConvertToInt());
      checks=n.intValue();
    }
    check(checks>=0 && checks<modes.size());
    if(spec.has("precisioneConfermata"))check(checks>0 && spec.get("precisioneConfermata").isBoolean());
    var categories=new HashMap<String,String>();
    if(spec.has("categorie")){
      var values=spec.get("categorie");
      check(values.isObject() && !values.isEmpty() && modes.getFirst()==Mode.nome);
      for(var entry:values.properties()){
        String canonical=words(entry.getKey());
        check(!canonical.isEmpty() && entry.getValue().isArray());
        alias(categories,canonical,canonical);
        for(var name:entry.getValue()){
          check(name.isTextual());
          alias(categories,words(name.textValue()),canonical);
        }
      }
    }else check(!spec.has("categoriaDa") && !spec.has("categoriaA"));
    int from=category(spec,"categoriaDa",rule.columns(),modes.size());
    int to=category(spec,"categoriaA",key==null || key.fields().isEmpty()?null:key.fields(),modes.size());
    return new LotReferenceProfile(scope,List.copyOf(modes),Map.copyOf(categories),from,to,checks,
        checks==0 || spec.path("precisioneConfermata").asBoolean(),
        spec.has("referenceProfile")?ReferenceWire.aliases(spec.get("referenceProfile")):List.of());
  }

  private static int category(JsonNode spec,String name,List<String> fields,int size){
    String field=spec.has(name)?str(spec,name):null;
    if(fields==null)return -1;
    check(new HashSet<>(fields).size()==fields.size() && fields.size()==size+(field==null?0:1));
    if(field==null)return -1;
    int index=fields.indexOf(field);
    check(index>=0);
    return index;
  }

  private static void alias(Map<String,String> categories,String name,String canonical){
    check(!name.isEmpty() && categories.computeIfAbsent(name,k->canonical).equals(canonical));
  }

  private static String words(String value){
    try{return CodelistV3.normalizedWords(value);}
    catch(IllegalArgumentException limit){
      if(!"G14_LIMIT".equals(limit.getMessage()))throw limit;
      return "";
    }
  }

  // On the offered side only, the posting's private original column holds
  // canonical evidence [category, checks...]. No extra raw cells are copied.
  Token project(List<JsonNode> parts,boolean offered){
    int separate=offered?targetCategory:sourceCategory;
    String category="";
    if(separate>=0){
      category=categories.get(words(parts.get(separate).asText()));
      if(category==null)return null;
    }
    var key=new ArrayList<String>(modes.size()-checks);
    var evidence=new ArrayList<JsonNode>(checks+1);
    for(int i=0;i<modes.size();i++){
      var mode=modes.get(i);
      String value=parts.get(separate>=0 && i>=separate?i+1:i).asText();
      if(!aliases.isEmpty()){
        var map=aliases.get(i);
        value=mode.apply(value);
        if(mode==Mode.nome && !map.isEmpty()){
          var expanded=new ArrayList<String>();
          for(String token:value.split(" "))Collections.addAll(expanded,map.getOrDefault(token,token).split(" "));
          expanded.sort(Mode::compare);
          value=String.join(" ",expanded);
        }else value=map.getOrDefault(value,value);
      }else if(mode==Mode.nome){
        value=words(value);
        if(i==0 && separate<0 && !categories.isEmpty()){
          // Longest whole prefix, before sorting. Never guess a truncated token.
          for(int end=value.length();end>0;end=value.lastIndexOf(' ',end-1)){
            String found=categories.get(value.substring(0,end));
            if(found==null)continue;
            category=found;
            value=value.substring(end).strip();
            break;
          }
        }
        var tokens=value.split(" ");
        Arrays.sort(tokens,Mode::compare);
        value=String.join(" ",tokens);
      }else value=mode.apply(value);
      if(value.isEmpty())return null;
      if(i==0)evidence.add(TextNode.valueOf(category));
      if(i<modes.size()-checks)key.add(value);
      else evidence.add(TextNode.valueOf(value));
    }
    return new Token(evidence,key);
  }
}
