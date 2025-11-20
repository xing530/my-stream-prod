//package com.stream.realtime.lululemon.flink_cdc.sensitive_word;
//
//import com.hankcs.algorithm.AhoCorasickDoubleArrayTrie;
//import java.util.*;
//
//public class SensitiveAC {
//
//    private final AhoCorasickDoubleArrayTrie<String> trie;
//
//    public SensitiveAC(Map<String, String> wordLevelMap) {
//        trie = new AhoCorasickDoubleArrayTrie<>();
//        trie.build(wordLevelMap);
//    }
//
//    public SensitiveResult check(String text) {
//        List<AhoCorasickDoubleArrayTrie.Hit<String>> hits = trie.parseText(text);
//
//        Set<String> hitWords = new HashSet<>();
//        boolean hasP0 = false;
//        boolean hasP1 = false;
//
//        for (AhoCorasickDoubleArrayTrie.Hit<String> hit : hits) {
//            hitWords.add(hit.keyword);
//
//            String lvl = hit.value;
//
//            if ("P0".equals(lvl)) hasP0 = true;
//            if ("P1".equals(lvl)) hasP1 = true;
//        }
//
//        String level = "P2";
//        String userFlag = "NORMAL";
//        boolean blocked = false;
//        int levelCode = 0;
//
//        if (hasP0) {
//            level = "P0";
//            userFlag = "BLACK_P0";
//            blocked = true;
//            levelCode = 356;
//        } else if (hasP1) {
//            level = "P1";
//            userFlag = "BLACK_P1";
//            blocked = true;
//            levelCode = 30;
//        }
//
//        return new SensitiveResult(level, blocked, userFlag, levelCode, new ArrayList<>(hitWords));
//    }
//}
