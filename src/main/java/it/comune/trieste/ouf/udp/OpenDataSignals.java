package it.comune.trieste.ouf.udp;

import java.text.Normalizer;
import java.util.*;
import java.util.regex.Pattern;

final class OpenDataSignals {
  enum Signal { TAX_CODE, IBAN, EMAIL, PHONE, PLATE, NAME_SHAPE, NEW_VALUE, LOCATION, FORMULA }

  // Onboarding RowCsvAccess.NAME and warning(): strip, 128 UTF-16 units, whole value.
  private static final Pattern NAME=Pattern.compile("\\p{Lu}[\\p{L}’'-]+(?: +\\p{Lu}[\\p{L}’'-]+){1,4}");
  private static final Pattern EMAIL=Pattern.compile("@[^\\s@;,\\.]+\\.[^\\s@;,\\.]+");
  private static final Pattern BLANK=Pattern.compile("[\\s\\p{Z}\u0085]"),INVISIBLE=Pattern.compile("\\p{Cf}");
  // A spreadsheet runs these cells when it opens the CSV. Changing the text would make the formats differ.
  private static final Pattern FORMULA=Pattern.compile("(?s)\\s*(?:=|[+@-].*[(|!]).*");
  private static final Pattern START=Pattern.compile("(?i)(?<![a-z0-9])[a-z]{2}\\d{2}");
  private static final int[] ODD={1,0,5,7,9,13,15,17,19,21,1,0,5,7,9,13,15,17,19,21,2,4,18,20,11,3,6,8,12,14,16,10,22,25,24,23};
  private final Pattern tax,phone,plate;
  private final Map<String,Integer> lengths=new HashMap<>();

  OpenDataSignals(OpenDataConfig.National profile){
    tax=Pattern.compile(profile.taxCode(),Pattern.CASE_INSENSITIVE);
    phone=Pattern.compile(profile.phone());
    plate=Pattern.compile(profile.plate(),Pattern.CASE_INSENSITIVE);
    profile.ibanLengths().forEach((country,n)->{
      if(!country.matches("[A-Za-z]{2}") || n<15 || n>34)throw new IllegalArgumentException("INVALID_IBAN_LENGTH");
      lengths.put(country.toUpperCase(Locale.ROOT),n);
    });
  }

  /** Pasted text often carries no-break spaces, invisible marks or full-width letters. */
  private static String plain(String value){
    if(value.chars().allMatch(c->c>=32 && c<127))return value.strip();
    return INVISIBLE.matcher(BLANK.matcher(Normalizer.normalize(value,Normalizer.Form.NFKC)).replaceAll(" "))
        .replaceAll("").strip();
  }

  EnumSet<Signal> detect(String value){
    var found=EnumSet.noneOf(Signal.class);
    String s=plain(value);
    if(s.isEmpty())return found;
    var codes=tax.matcher(s);
    while(codes.find())if(validTax(codes.group())){found.add(Signal.TAX_CODE);break;}
    if(iban(s))found.add(Signal.IBAN);
    var mail=EMAIL.matcher(s);
    while(mail.find())if(mail.start()>0 && !Character.isWhitespace(s.charAt(mail.start()-1))){
      found.add(Signal.EMAIL);
      break;
    }
    if(isPhone(s,phone))found.add(Signal.PHONE);
    if(plate.matcher(s).matches())found.add(Signal.PLATE);
    if(s.length()<=128 && NAME.matcher(s).matches())found.add(Signal.NAME_SHAPE);
    if(FORMULA.matcher(value).matches())found.add(Signal.FORMULA);
    return found;
  }

  // A whole cell written as a date is not a phone, even when that day does not exist in the calendar. Some write the month first.
  private static final Pattern DATE_SHAPE=Pattern.compile(
      "(?:[12]\\d{3}([.-])\\d{2}\\1\\d{2}|(?:0?[1-9]|[12]\\d|3[01])([./-])(?:0?[1-9]|[12]\\d|3[01])\\2[12]\\d{3})"
      +"(?:[T ]\\d{2}:\\d{2}(?::\\d{2}(?:[.,]\\d{1,9})?)? ?(?:Z|[+-]\\d{2}:?\\d{2})?)?");

  private static boolean isPhone(String s,Pattern phone){
    return !DATE_SHAPE.matcher(s).matches() && phone.matcher(s).find();
  }

  private static boolean validTax(String text){
    String code=text.replace(" ","").toUpperCase(Locale.ROOT);
    if(code.length()!=16)return false;
    int total=0;
    for(int i=0;i<15;i++){
      int n=Character.digit(code.charAt(i),36);
      if(n<0)return false;
      total+=(i%2==0?ODD[n]:n<10?n:n-10);
    }
    return code.charAt(15)=='A'+total%26;
  }

  // Test each possible end, including a space before the next word. No large integers.
  private boolean iban(String text){
    var start=START.matcher(text);
    while(start.find()){
      String prefix=start.group().toUpperCase(Locale.ROOT);
      int size=lengths.getOrDefault(prefix.substring(0,2),0);
      int rem=0,n=4;
      for(int i=start.end();i<text.length() && n<(size==0?34:size);i++){
        char c=text.charAt(i);
        if(Character.isWhitespace(c))continue;
        if(!alnum(c))break;
        rem=step(rem,c);
        n++;
        if((size==0?n>=15:n==size) && (i+1==text.length() || !alnum(text.charAt(i+1)))){
          int check=rem;
          for(int k=0;k<4;k++)check=step(check,prefix.charAt(k));
          if(check==1)return true;
        }
      }
    }
    return false;
  }

  private static boolean alnum(char c){return c<128 && Character.isLetterOrDigit(c);}
  private static int step(int rem,char c){
    int n=Character.digit(c,36);
    return (rem*(n<10?10:100)+n)%97;
  }
}
