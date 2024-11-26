public class TestSplitJavaCode {
boolean[] rewrite$24 = new boolean[2];
int[][] rewrite$25 = new int[1][];
int[] rewrite$26 = new int[16];

{
rewrite$26[15] = 1;
}























public TestSplitJavaCode(int[] b) {
TestSplitJavaCode_split9(b);

TestSplitJavaCode_split10(b);

TestSplitJavaCode_split11(b);

TestSplitJavaCode_split12(b);

TestSplitJavaCode_split13(b);

TestSplitJavaCode_split14(b);

TestSplitJavaCode_split15(b);















}
void TestSplitJavaCode_split9(int[] b) {

    this.rewrite$25[0] = b;
    rewrite$26[0] = this.rewrite$25[0][0] + b[0];
    System.out.println("b0 = " + rewrite$26[0]);
    rewrite$26[1] = this.rewrite$25[0][1] + b[1];
}

void TestSplitJavaCode_split10(int[] b) {
    System.out.println("b1 = " + rewrite$26[1]);
    rewrite$26[2] = this.rewrite$25[0][2] + b[2];
    System.out.println("b2 = " + rewrite$26[2]);
}

void TestSplitJavaCode_split11(int[] b) {
    rewrite$26[3] = this.rewrite$25[0][3] + b[3];
    System.out.println("b3 = " + rewrite$26[3]);
    rewrite$26[4] = this.rewrite$25[0][4] + b[4];
}

void TestSplitJavaCode_split12(int[] b) {
    System.out.println("b4 = " + rewrite$26[4]);
    rewrite$26[5] = this.rewrite$25[0][5] + b[5];
    System.out.println("b5 = " + rewrite$26[5]);
}

void TestSplitJavaCode_split13(int[] b) {
    rewrite$26[6] = this.rewrite$25[0][6] + b[6];
    System.out.println("b6 = " + rewrite$26[6]);
    rewrite$26[7] = this.rewrite$25[0][7] + b[7];
}

void TestSplitJavaCode_split14(int[] b) {
    System.out.println("b7 = " + rewrite$26[7]);
    rewrite$26[8] = this.rewrite$25[0][8] + b[8];
    System.out.println("b8 = " + rewrite$26[8]);
}

void TestSplitJavaCode_split15(int[] b) {
    rewrite$26[9] = this.rewrite$25[0][9] + b[9];
    System.out.println("b9 = " + rewrite$26[9]);
}


public void myFun1(int a) {
    rewrite$24[0] = false;
myFun1_split16(a);

myFun1_split17(a);

myFun1_split18(a);

myFun1_split19(a);
    if (rewrite$24[0]) { return; }








}
void myFun1_split16(int a) {

    this.rewrite$26[15] = a;
    rewrite$25[0][0] += rewrite$25[0][1];
    rewrite$25[0][1] += rewrite$25[0][2];
    rewrite$25[0][2] += rewrite$25[0][3];
    rewrite$26[10] = rewrite$25[0][0] + rewrite$25[0][1];
    rewrite$26[11] = rewrite$25[0][1] + rewrite$25[0][2];
}

void myFun1_split17(int a) {
    rewrite$26[12] = rewrite$25[0][2] + rewrite$25[0][0];
}

void myFun1_split18(int a) {
    for (int x : rewrite$25[0]) {rewrite$26[13] = x;
        System.out.println(rewrite$26[13] + rewrite$26[10] + rewrite$26[11] + rewrite$26[12]);
}
}

void myFun1_split19(int a) {
    if (rewrite$26[10] > 0) {
        myFun1_trueFilter6(a);

    }
    else {
        rewrite$25[0][0] += 50;
        rewrite$25[0][1] += 100;
        rewrite$25[0][2] += 150;
        rewrite$25[0][3] += 200;
        rewrite$25[0][4] += 250;
        rewrite$25[0][5] += 300;
        rewrite$25[0][6] += 350;
        { rewrite$24[0] = true; return; }
    }
}




void myFun1_trueFilter6(int a){
    myFun1_trueFilter6_split20(a);

    myFun1_trueFilter6_split21(a);

}
void myFun1_trueFilter6_split20(int a) {

    rewrite$25[0][0] += 100;
}

void myFun1_trueFilter6_split21(int a) {
    if (rewrite$26[11] > 0) {
        rewrite$25[0][1] += 100;
        if (rewrite$26[12] > 0) {
            rewrite$25[0][2] += 100;
} else {
            rewrite$25[0][2] += 50;
}
} else {
        rewrite$25[0][1] += 50;
}
}




public int myFun2(int[] a) { myFun2Impl(a); return rewrite$26[14]; }

void myFun2Impl(int[] a) {
    rewrite$24[1] = false;
    myFun2Impl_split22(a);

    myFun2Impl_split23(a);
    if (rewrite$24[1]) { return; }





}
void myFun2Impl_split22(int[] a) {

a[0] += 1;
a[1] += 2;
a[2] += 3;
a[3] += 4;
a[4] += 5;
}

void myFun2Impl_split23(int[] a) {
    { rewrite$26[14] = a[0] + a[1] + a[2] + a[3] + a[4]; { rewrite$24[1] = true; return; } }
}

}
