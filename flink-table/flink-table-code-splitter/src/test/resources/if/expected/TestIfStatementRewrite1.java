/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

public class TestIfStatementRewrite1 {
	public void myFun1(int[] a, int[] b) throws RuntimeException {
		if (a[0] == 0) {
			myFun1_trueFilter1(a, b);

		}
		else {
			myFun1_falseFilter2(a, b);

		}

	}
	void myFun1_trueFilter1(int[] a, int[] b) throws RuntimeException{
		System.out.println("0");
		System.out.println("0");
		if (a[1] == 0) {
			myFun1_trueFilter1_trueFilter3(a, b);

		}
		else {
			myFun1_trueFilter1_falseFilter4(a, b);

		}

	}
	void myFun1_trueFilter1_trueFilter3(int[] a, int[] b) throws RuntimeException{
		System.out.println("1");
		System.out.println("2");
		if (a[2] == 0) {
			myFun1_trueFilter1_trueFilter3_trueFilter7(a, b);

		}
		else {
			myFun1_trueFilter1_trueFilter3_falseFilter8(a, b);

		}

	}
	void myFun1_trueFilter1_trueFilter3_trueFilter7(int[] a, int[] b) throws RuntimeException{
		a[2] = 1;
		a[22] = 1;
	}


	void myFun1_trueFilter1_trueFilter3_falseFilter8(int[] a, int[] b) throws RuntimeException{
		a[2] = b[2];
		a[22] = b[2];
	}




	void myFun1_trueFilter1_falseFilter4(int[] a, int[] b) throws RuntimeException{
		a[1] = b[1];
		a[2] = b[2];
	}




	void myFun1_falseFilter2(int[] a, int[] b) throws RuntimeException{
		System.out.println("3");
		System.out.println("3");
		if (a[1] == 1) {
			myFun1_falseFilter2_trueFilter5(a, b);

		}
		else {
			myFun1_falseFilter2_falseFilter6(a, b);

		}

	}
	void myFun1_falseFilter2_trueFilter5(int[] a, int[] b) throws RuntimeException{
		a[0] = b[0];
		a[1] = b[1];
		a[2] = b[2];
	}


	void myFun1_falseFilter2_falseFilter6(int[] a, int[] b) throws RuntimeException{
		a[0] = 2 * b[0];
		a[1] = 2 * b[1];
		a[2] = 2 * b[2];
	}




}
