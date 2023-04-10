package org.apache.flink.runtime.util;

import java.util.BitSet;

public class StrUtil {
	public static String getReadableStr(BitSet bitSet) {
		StringBuilder sb = new StringBuilder();
		for(int i = 0; i < bitSet.length();  i++ ) {
			sb.append(bitSet.get(i) ? 1: 0);
		}
		return sb.toString();
	}
}
