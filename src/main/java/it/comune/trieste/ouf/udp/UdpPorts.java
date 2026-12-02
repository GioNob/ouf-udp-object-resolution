package it.comune.trieste.ouf.udp;

import java.util.*;

public final class UdpPorts {
  private UdpPorts(){}
  public interface ResolutionConfigurationPort {ResolutionProfile resolve(String bundleRef,String typeCode);}
  public interface MaterializationConfigurationPort {MaterializationProfile resolve(String bundleRef,String typeCode);}
  public interface RelationshipConfigurationPort {RelationshipProfile resolve(String bundleRef,String typeCode);}
  public interface SpatialConfigurationPort {SpatialProfile resolve(String bundleRef,String typeCode);}
  public record ResolutionProfile(String strategyId,String strategyVersion,String policyRef,String canonicalType,String canonicalKeyProperty,String matchProperty,WeightedIdentity.Policy weighted,
      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) String categoryIri){
    public ResolutionProfile {if(categoryIri!=null)IdentityCategory.requireAbsolute(categoryIri);}
    public ResolutionProfile(String strategyId,String strategyVersion,String policyRef,String canonicalType,String canonicalKeyProperty,String matchProperty,WeightedIdentity.Policy weighted){this(strategyId,strategyVersion,policyRef,canonicalType,canonicalKeyProperty,matchProperty,weighted,null);}
    ResolutionProfile withCategory(IdentityCategory category){return new ResolutionProfile(strategyId,strategyVersion,policyRef,canonicalType,canonicalKeyProperty,matchProperty,weighted,category==null?null:category.conceptIri());}
    public ResolutionProfile(String strategyId,String strategyVersion,String policyRef,String canonicalType,String canonicalKeyProperty,String matchProperty){this(strategyId,strategyVersion,policyRef,canonicalType,canonicalKeyProperty,matchProperty,null);}
  }
  public record PropertyRule(String sourceField,String propertyIri,String datatype,String accessLabel,List<String> authorityOrder,@com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) LinkedPropertyReconciler.Rule reconciliation,
      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) CanonicalValueType valueType) {
    public PropertyRule(String sourceField,String propertyIri,String datatype,String accessLabel,List<String> authorityOrder,LinkedPropertyReconciler.Rule reconciliation){this(sourceField,propertyIri,datatype,accessLabel,authorityOrder,reconciliation,null);}
    public PropertyRule(String sourceField,String propertyIri,String datatype,String accessLabel,List<String> authorityOrder){this(sourceField,propertyIri,datatype,accessLabel,authorityOrder,null);}
    CanonicalValueType canonicalType(){
      if(valueType!=null)return valueType;
      String id=CanonicalValueType.BASE.get(datatype);
      return id==null?null:CanonicalValueType.base(id,false);
    }
    Object normalizeGeometry(Object value){
      var type=canonicalType();
      if(value==null || type==null || !type.containsGeometry())return value;
      if(!type.list() && reconciliation!=null && "MULTI".equals(reconciliation.cardinality()) && value instanceof List<?> items)
        return items.stream().map(type::normalizeItemGeometry).toList();
      return type.normalizeGeometry(value);
    }
    public PropertyRule{authorityOrder=List.copyOf(authorityOrder);if(reconciliation!=null)LinkedPropertyReconciler.validate(datatype,reconciliation,authorityOrder,valueType);}
  }
  public record MaterializationProfile(String policyRef,List<PropertyRule> properties,Set<String> bitemporalProperties,int checkpointInterval) {
    public MaterializationProfile(String policyRef,List<PropertyRule> properties){this(policyRef,properties,Set.of(),1);}
    public MaterializationProfile{properties=List.copyOf(properties);bitemporalProperties=Set.copyOf(bitemporalProperties);for(var property:properties)if(property.reconciliation()!=null&&bitemporalProperties.contains(property.propertyIri())&&("MULTI".equals(property.reconciliation().cardinality())||property.reconciliation().deletionField()!=null))throw LinkedPropertyReconciler.invalid();if(checkpointInterval<1)throw new IllegalArgumentException("UDP_CHECKPOINT_INTERVAL_INVALID");}
  }
  public record RelationshipRule(String sourceField,String relationIri,String targetCanonicalType,String targetPropertyIri,String resolutionStrategy,String onNoMatch,String accessLabel,boolean selfLoopAllowed){}
  public record RelationshipProfile(String policyRef,List<RelationshipRule> relationships) {public RelationshipProfile{relationships=List.copyOf(relationships);}}
  public record GeometryRule(String sourceField,String expectedSourceCrs,int canonicalSrid,String normalizationVersion,String accessLabel,CrsPolicy crsPolicy,String geometryRole){
    public GeometryRule {geometryRole=geometryRole==null?"PRIMARY":geometryRole;if(!geometryRole.matches("[A-Z][A-Z0-9_]{0,63}"))throw new IllegalArgumentException("UDP_GEOMETRY_ROLE_INVALID");}
    public GeometryRule(String sourceField,String expectedSourceCrs,int canonicalSrid,String normalizationVersion,String accessLabel,CrsPolicy crsPolicy){this(sourceField,expectedSourceCrs,canonicalSrid,normalizationVersion,accessLabel,crsPolicy,"PRIMARY");}
    public GeometryRule(String sourceField,String expectedSourceCrs,int canonicalSrid,String normalizationVersion,String accessLabel){this(sourceField,expectedSourceCrs,canonicalSrid,normalizationVersion,accessLabel,null);}
  }
  public record CrsPolicy(String sourceAxisOrder,String mismatchAction,CrsOperation sourceOperation,CrsOperation servingOperation){}
  public record CrsControlPoint(double sourceX,double sourceY,double targetX,double targetY,double tolerance){}
  public record CrsOperation(String operationId,int sourceSrid,int targetSrid,String pipeline,String projVersion,
      Double accuracyMeters,String accuracyStatement,List<Double> sourceBounds,List<CrsControlPoint> controlPoints,
      Map<String,String> requiredGrids,String resourceVersion){}
  public record SpatialRelationshipRule(String relationIri,String targetCanonicalType,String predicate,String onNoMatch,Double maxDistanceMeters,Double minOverlapRatio,Double rankingMarginMeters,String accessLabel,boolean selfLoopAllowed){}
  public record SpatialProfile(String policyRef,GeometryRule geometry,List<SpatialRelationshipRule> relationships) {public SpatialProfile{relationships=List.copyOf(relationships);}}
}

