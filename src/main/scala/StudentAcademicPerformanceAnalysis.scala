//> using scala 2.13.16
//> using dep org.apache.spark:spark-core_2.13:4.0.1

import org.apache.spark.{SparkConf, SparkContext}

case class Student(
  studentId: Int,
  name: String,
  department: String,
  semester: Int,
  marks: Double
)

object StudentAcademicPerformanceAnalysis {

  def main(args: Array[String]): Unit = {

    val conf = new SparkConf()
      .setAppName("Student Academic Performance Analysis")
      .setMaster("local[*]")
      .set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1")

    val sc = new SparkContext(conf)
    sc.setLogLevel("ERROR")

    try {
      // Task 1 and 2: Create Student objects and convert them into an RDD.
      val students = Seq(
        Student(101, "Aarav", "CSE", 5, 86.0),
        Student(102, "Diya", "ECE", 5, 72.0),
        Student(103, "Rohan", "CSE", 5, 91.0),
        Student(104, "Meera", "AIDA", 5, 78.0),
        Student(105, "Kabir", "ECE", 5, 68.0),
        Student(106, "Ananya", "AIDA", 5, 95.0),
        Student(107, "Ishaan", "CSE", 5, 74.0),
        Student(108, "Sara", "IT", 5, 82.0),
        Student(109, "Arjun", "IT", 5, 89.0),
        Student(110, "Tara", "ECE", 5, 77.0),
        Student(111, "Vivaan", "AIDA", 5, 88.0),
        Student(112, "Myra", "CSE", 5, 69.0)
      )

      val studentRDD = sc.parallelize(students, 3)

      // Task 3(a): Display all student records.
      println()
      println("========== 1. ALL STUDENT RECORDS ==========")
      studentRDD.collect().sortBy(_.studentId).foreach(println)

      // Task 3(b): Filter students who scored more than 75.
      val above75RDD = studentRDD.filter(_.marks > 75.0)

      println()
      println("========== 2. STUDENTS SCORING MORE THAN 75 ==========")
      above75RDD.collect().sortBy(_.studentId).foreach(println)
      println("Total students scoring more than 75: " + above75RDD.count())

      // Task 3(c): Count students in each department.
      val departmentCountRDD = studentRDD
        .map(student => (student.department, 1))
        .reduceByKey(_ + _)

      println()
      println("========== 3. DEPARTMENT-WISE STUDENT COUNT ==========")
      departmentCountRDD.collect().sortBy(_._1).foreach {
        case (department, count) =>
          println(department + " : " + count)
      }

      // Task 3(d): Calculate average marks.
      val totalMarks = studentRDD.map(_.marks).sum()
      val totalStudents = studentRDD.count()
      val averageMarks = totalMarks / totalStudents.toDouble

      println()
      println("========== 4. AVERAGE MARKS ==========")
      println(f"Average marks: $averageMarks%.2f")

      // Task 3(e): Find the student with the highest marks.
      val topper = studentRDD.reduce { (student1, student2) =>
        if (student1.marks >= student2.marks) student1 else student2
      }

      println()
      println("========== 5. STUDENT WITH HIGHEST MARKS ==========")
      println(topper)

      // Task 4 and 5: Demonstrate transformations, actions and lazy evaluation.
      // filter() and map() are transformations. They are evaluated when an action runs.
      val transformedRDD = studentRDD
        .filter(_.marks > 75.0)
        .map(student => (student.name, student.marks))

      println()
      println("========== 6. TRANSFORMATIONS, ACTIONS AND LAZY EVALUATION ==========")
      println("Transformations defined: filter() and map().")
      println("The transformations execute when an action is called.")
      println("Action - count(): " + transformedRDD.count())
      println("Action - collect():")
      transformedRDD.collect().sortBy(_._1).foreach {
        case (name, marks) =>
          println(name + " : " + marks)
      }

      // Task 6: Display RDD lineage (dependency information used by Spark's DAG scheduler).
      println()
      println("========== 7. RDD LINEAGE / DAG DEPENDENCIES ==========")
      println(transformedRDD.toDebugString)

      // Task 7: Display how records are distributed across RDD partitions.
      println()
      println("========== 8. PARTITION-WISE RECORD DISTRIBUTION ==========")
      val partitionDetails = studentRDD.mapPartitionsWithIndex {
        (partitionIndex, records) =>
          val recordList = records.map { student =>
            student.studentId + "-" + student.name
          }.mkString(", ")
          Iterator("Partition " + partitionIndex + ": " + recordList)
      }

      partitionDetails.collect().sortBy(_.takeWhile(_ != ':')).foreach(println)
      println("Total number of partitions: " + studentRDD.getNumPartitions)

      println()
      println("========== ASSIGNMENT 1 COMPLETED SUCCESSFULLY ==========")

    } finally {
      sc.stop()
    }
  }
}
