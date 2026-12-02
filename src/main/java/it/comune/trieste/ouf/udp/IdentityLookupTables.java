package it.comune.trieste.ouf.udp;

/** Selects the physical lookup written by one category scope during the V39 return window. */
enum IdentityLookupTables {
  UNCATEGORIZED("ouf_udp.identity_lookup_", "tenant_id,canonical_class,policy_ref,policy_version"),
  CATEGORIZED("ouf_udp.category_identity_lookup_", "tenant_id,canonical_class,category_iri,policy_ref,policy_version");

  private final String tablePrefix;
  private final String conflictColumns;

  IdentityLookupTables(String tablePrefix, String conflictColumns) {
    this.tablePrefix = tablePrefix;
    this.conflictColumns = conflictColumns;
  }

  static IdentityLookupTables forCategory(String categoryIri) {
    return categoryIri == null ? UNCATEGORIZED : CATEGORIZED;
  }

  String sql(String template) {
    return template.replace("@lookup@", tablePrefix).replace("@conflictColumns@", conflictColumns);
  }
}
